"""Greedy best-score-first 1:1 bipartite assignment.

When multiple candidates compete for the same source row, the highest-
scoring pair wins. Both rows in a winning pair are marked as "claimed"
and cannot participate in further assignments.
"""

from collections.abc import Iterable
from typing import TYPE_CHECKING, Literal, Protocol

if TYPE_CHECKING:
    from moneybin.matching.scoring import CandidatePair


class _Matchable(Protocol):
    """Structural interface for candidate pairs (dedup or transfer)."""

    @property
    def source_type_a(self) -> str: ...
    @property
    def source_transaction_id_a(self) -> str: ...
    @property
    def source_type_b(self) -> str: ...
    @property
    def source_transaction_id_b(self) -> str: ...
    @property
    def confidence_score(self) -> float: ...
    @property
    def account_id_a(self) -> str | None: ...
    @property
    def account_id_b(self) -> str | None: ...


def _claim_key(pair: _Matchable, side: Literal["a", "b"]) -> str:
    """Build a claim key for greedy assignment.

    For transfer pairs (which have account_id_a/account_id_b), include
    account_id to prevent false collisions when account-scoped IDs repeat
    across different accounts.
    """
    if side == "a":
        st = pair.source_type_a
        stid = pair.source_transaction_id_a
        acct = pair.account_id_a
    else:
        st = pair.source_type_b
        stid = pair.source_transaction_id_b
        acct = pair.account_id_b

    if acct is not None:
        return f"{st}|{acct}|{stid}"
    return f"{st}|{stid}"


def assign_greedy[T: _Matchable](candidates: list[T]) -> list[T]:
    """Assign candidate pairs using greedy best-score-first.

    Args:
        candidates: Scored candidate pairs (any order).

    Returns:
        Non-overlapping subset of pairs, highest scores first.
    """
    sorted_candidates = sorted(
        candidates, key=lambda c: c.confidence_score, reverse=True
    )
    claimed: set[str] = set()
    assigned: list[T] = []

    for pair in sorted_candidates:
        key_a = _claim_key(pair, "a")
        key_b = _claim_key(pair, "b")
        if key_a not in claimed and key_b not in claimed:
            claimed.add(key_a)
            claimed.add(key_b)
            assigned.append(pair)

    return assigned


# (source_type, source_transaction_id, account_id) — the full triple is the
# node identity. The Stage-1 prep fold (int_transactions__matched.sql) packs
# nodes as source_type || '|' || source_transaction_id grouped per account_id;
# this union-find MUST key on the same 3-tuple so the matcher and the fold
# compute identical components. Stripping source_type would silently diverge.
type NodeKey = tuple[str, str, str]

# (source_type, source_origin, source_file) — identifies one physical import
# source. The cardinality unit for assign_components: two rows sharing this key
# came from the same file and are therefore distinct transactions, never
# duplicates of each other.
type SourceKey = tuple[str, str, str]


def _node_a(pair: "CandidatePair") -> NodeKey:
    return (pair.source_type_a, pair.source_transaction_id_a, pair.account_id)


def _node_b(pair: "CandidatePair") -> NodeKey:
    return (pair.source_type_b, pair.source_transaction_id_b, pair.account_id)


class UnionFind:
    """Connected-component union-find over node keys.

    Public because dedup component identity must be computed identically in
    three places — `assign_components` (matcher), `engine` (transfer
    secondary-exclusion), and the pending-match clustering — and the prep fold.
    """

    def __init__(self) -> None:
        """Initialize an empty union-find."""
        self._parent: dict[NodeKey, NodeKey] = {}

    def find(self, x: NodeKey) -> NodeKey:
        """Return the canonical root of x's set, with path compression."""
        self._parent.setdefault(x, x)
        root = x
        while self._parent[root] != root:
            root = self._parent[root]
        while self._parent[x] != root:  # path compression
            self._parent[x], x = root, self._parent[x]
        return root

    def union(self, a: NodeKey, b: NodeKey) -> bool:
        """Merge a and b. Return True if they were in different sets (edge added)."""
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return False
        self._parent[ra] = rb
        return True


def connected_components(
    edges: Iterable[tuple[NodeKey, NodeKey]],
) -> list[list[NodeKey]]:
    """Group the nodes touched by ``edges`` into connected components.

    Returns one member list per component; each touched node appears in exactly
    one list. The single grouping primitive shared by transfer secondary-
    exclusion and pending-match clustering (the matcher's `assign_components` is
    distinct — it builds the spanning forest incrementally rather than grouping
    a fixed edge set).
    """
    uf = UnionFind()
    seen: set[NodeKey] = set()
    ordered: list[NodeKey] = []
    for a, b in edges:
        uf.union(a, b)
        for node in (a, b):
            if node not in seen:
                seen.add(node)
                ordered.append(node)
    groups: dict[NodeKey, list[NodeKey]] = {}
    for node in ordered:
        groups.setdefault(uf.find(node), []).append(node)
    return list(groups.values())


def assign_components(
    candidates: "list[CandidatePair]",
    *,
    seed_edges: list[tuple[NodeKey, NodeKey]],
    native_scopes: dict[str, tuple[str, str]] | None = None,
) -> "list[CandidatePair]":
    """Greedy spanning-forest assignment via union-find.

    Seeds with existing active edges so a new copy attaches to a pre-existing
    component and redundant edges are never re-proposed. Processes candidates
    best-confidence-first with a deterministic tiebreak; keeps an edge only when
    it joins two distinct components (N-1 edges per group, no cycles).

    Cardinality guard: an edge is rejected when it would put two rows from the
    same physical source — keyed on ``(source_type, source_origin, source_file)``
    — into one component. Within a single import file every row is a distinct
    transaction (distinct FITID / content-hash; within-source dedup only ever
    pairs across *different* files), so two rows from one file can never be
    duplicates of each other. Keying on the full triple (not the file string
    alone) keeps two *different* sources distinct even if their file strings
    collide, e.g. a ``march.csv`` and a ``march.ofx`` of the same account. The
    guard makes exact-key auto-merge pair N true duplicates 1:1 instead of
    collapsing all-to-all and silently deleting a real transaction. Nodes with an
    unknown file (None — e.g. seed-only nodes or unit fixtures) impose no
    constraint. SimpleFIN instead constrains native account scope across batches;
    Raw identity evidence also constrains seed-only nodes absent from candidates.
    An unresolvable native seed freezes component extension without rewriting it.
    """
    native_scopes = native_scopes or {}
    uf = UnionFind()
    for a, b in seed_edges:
        uf.union(a, b)

    # Physical sources present in each component, keyed by current union-find
    # root. Seeded from candidate nodes (seed-only nodes contribute nothing and
    # never block). A source key is (source_type, source_origin, source_file).
    comp_sources: dict[NodeKey, set[SourceKey]] = {}

    def _register(node: NodeKey, source_key: SourceKey | None) -> None:
        if source_key is not None:
            comp_sources.setdefault(uf.find(node), set()).add(source_key)

    unknown_native_nodes: set[NodeKey] = set()

    def _native_key(node: NodeKey, origin: str | None) -> SourceKey | None:
        scope = native_scopes.get(node[1])
        if scope is not None:
            return ("simplefin", *scope)
        # An unknown seed cannot safely gain any new member; candidates still
        # constrain each other within their stated native origin.
        unknown_native_nodes.add(node)
        return ("simplefin", origin, "") if origin is not None else None

    for edge in seed_edges:
        for node in edge:
            if node[0] == "simplefin":
                _register(node, _native_key(node, None))

    def _source_key_a(pair: "CandidatePair") -> SourceKey | None:
        if pair.source_type_a == "simplefin":
            return _native_key(_node_a(pair), pair.source_origin_a)
        if pair.source_file_a is None:
            return None
        return (pair.source_type_a, pair.source_origin_a, pair.source_file_a)

    def _source_key_b(pair: "CandidatePair") -> SourceKey | None:
        if pair.source_type_b == "simplefin":
            return _native_key(_node_b(pair), pair.source_origin_b)
        if pair.source_file_b is None:
            return None
        return (pair.source_type_b, pair.source_origin_b, pair.source_file_b)

    for pair in candidates:
        _register(_node_a(pair), _source_key_a(pair))
        _register(_node_b(pair), _source_key_b(pair))

    frozen_roots = {
        uf.find(node)
        for edge in seed_edges
        for node in edge
        if node in unknown_native_nodes
    }
    ordered = sorted(
        candidates,
        key=lambda c: (
            -c.confidence_score,
            c.source_type_a,
            c.source_transaction_id_a,
            c.source_type_b,
            c.source_transaction_id_b,
        ),
    )
    # A node paired with itself in one origin is one source row stored under
    # several account keys. Union-find reads that as already connected, but the
    # prep fold only collapses copies a decision names, so record one edge per
    # node. Across origins the shared id proves nothing, so that pair is dropped.
    recorded_repeats = {a for a, b in seed_edges if a == b}
    added: list[CandidatePair] = []
    for pair in ordered:
        node = _node_a(pair)
        if node == _node_b(pair):
            same_origin = pair.source_origin_a == pair.source_origin_b
            if same_origin and node not in recorded_repeats:
                recorded_repeats.add(node)
                added.append(pair)
            continue
        root_a, root_b = uf.find(_node_a(pair)), uf.find(_node_b(pair))
        if root_a in frozen_roots or root_b in frozen_roots:
            continue
        if root_a == root_b:
            continue  # already connected — redundant edge
        sources_a = comp_sources.get(root_a, set())
        sources_b = comp_sources.get(root_b, set())
        if sources_a & sources_b:
            continue  # would co-locate two rows from one source — distinct txns
        uf.union(_node_a(pair), _node_b(pair))
        comp_sources[uf.find(_node_a(pair))] = sources_a | sources_b
        added.append(pair)
    return added


def remerged_pairs(
    assigned: "list[CandidatePair]",
    *,
    seed_edges: list[tuple[NodeKey, NodeKey]],
    undone: list[tuple[NodeKey, NodeKey]],
) -> "list[CandidatePair]":
    """The assigned pairs that would put two rows someone separated back together.

    Asked of the component, not the pair: once A-B is undone, a third copy C can
    still join them through A-C and C-B. ``assigned`` must be in the order
    :func:`assign_components` returned it, since each edge grows the components
    the next one is judged against.
    """
    if not undone:
        return []
    uf = UnionFind()
    for a, b in seed_edges:
        uf.union(a, b)
    held: list[CandidatePair] = []
    for pair in assigned:
        node_a, node_b = _node_a(pair), _node_b(pair)
        joining = {uf.find(node_a), uf.find(node_b)}
        # One row stored twice is a pair of one node, which joins nothing.
        if (node_a, node_b) in undone or (
            len(joining) == 2
            and any({uf.find(x), uf.find(y)} == joining for x, y in undone)
        ):
            held.append(pair)
        uf.union(node_a, node_b)
    return held
