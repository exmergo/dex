**A `.dex/config.yml` write that fails leaves nothing beside the config.**
`dex config set --confirm` and `dex config unset --confirm` write the new text
to a sibling file, `.dex/.config.yml.dex-edit`, and move it into place. Where
that write failed (a full disk, a file size limit), the config was left as it
was, but the partly written sibling stayed beside it. It is now removed, on
Windows too where the config is read-only and the write fails for that.
