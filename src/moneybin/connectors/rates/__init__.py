"""External exchange-rate feeds.

One adapter behind one Protocol, pulling public reference rates into
raw.exchange_rates. Provider identity is data in the `source` column, so adding
one needs no runtime registration.

Import from the submodules: re-exporting the adapter here would load its web
client for every caller that only needs the protocol.
"""
