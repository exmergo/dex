**`dex procedure --check <file> --against-latest` warns when a newer release
changed the procedure your copy follows.** `--check` compares a copy with the
engine that runs it, so a project on an older release read `current` even when a
newer one had changed the rules. With the flag, Dex reads the latest version from
PyPI and its procedure from GitHub, and such a copy is `behind`, with both
versions, both digests and how to upgrade this install. An older version whose
procedure did not change is still `current`, and with no network the copy is
`unchecked` with a `reason_code`. Neither fails the check. Without the flag Dex
sends no request, as before
([#1631](https://github.com/exmergo/dex/issues/1631)).
