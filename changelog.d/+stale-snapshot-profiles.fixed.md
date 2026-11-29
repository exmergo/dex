**`maintain snapshot` no longer pins a cached profile a build has moved past.**
Before pinning the exploration cache, it compares each profile's columns with
the relation's free table metadata and reads the relation's last successful dbt
build. A profile whose columns changed is pinned from the metadata, so the next
`maintain check` no longer reports the columns a build added as `column_added`;
one older than the relation's last build is pinned with refreshed row counts.
Both are reported under `data.baseline.profile_check` with the
`explore profile --refresh` that restores them, and a half the snapshot could
not check says `unchecked` with a reason.
