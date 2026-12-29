"""Only this attempt's runtime and recipients may inform a check."""

from dataclasses import replace

import pytest

from moneybin.services.assistant_setup.connection import (
    ConnectionAttempt,
    ConnectionEvidence,
    ConnectionSession,
    ObservedConnection,
)


def test_private_binding_is_unique_and_required_for_each_check() -> None:
    binding = ConnectionAttempt("example", "claude", "cli")
    session = ConnectionSession(binding)
    assert binding.attempt != session.id
    other = ConnectionAttempt("example", "claude", "cli")
    assert binding.attempt != other.attempt
    for mismatch in (
        other,
        replace(binding, assistant="chatgpt"),
        replace(binding, profile="other"),
    ):
        with pytest.raises(ValueError):
            session.checked(ConnectionEvidence(mismatch, "generation", True, True))


def test_only_one_matching_current_connection_is_attributable() -> None:
    binding = ConnectionAttempt("example", "chatgpt", "harness")
    session = ConnectionSession(binding)
    evidence = ConnectionEvidence(binding, "generation", False, True)
    item = ObservedConnection(binding, "generation", "private")
    assert session.checked(evidence).phase == "waiting_for_runtime"
    unrelated = (
        replace(item, binding=replace(binding, profile="other")),
        replace(item, binding=replace(binding, assistant="claude")),
        replace(item, binding=replace(binding, attempt="other")),
        replace(item, generation="other"),
    )
    running = replace(evidence, available=True, connections=unrelated)
    waiting = session.checked(running)
    assert waiting.phase == "waiting_for_connection" and not waiting.connections
    observed = waiting.checked(replace(running, connections=(*unrelated, item)))
    assert observed.phase == "connection_observed"
    assert len(observed.connections) == 1
    assert observed.connections[0].id != item.connection_id
    ambiguous = replace(item, connection_id="another")
    assert (
        observed.checked(replace(running, connections=(item, ambiguous))).phase
        == "ambiguous"
    )
    assert not observed.checked(
        replace(running, generation="new", connections=(item,))
    ).connections
