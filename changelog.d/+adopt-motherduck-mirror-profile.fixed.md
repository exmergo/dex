**`dex init --mode adopt` accepts the `duckdb` profile Dex renders for a
MotherDuck project.** A project `dex init --mode new --connector motherduck`
created points dbt at the local mirror through a `duckdb` profile, so adopting
it with the `motherduck` connector reported a conflict with the profile type.
Adopt now recognizes that profile when its path is the configured mirror and
keeps the `motherduck` connector. A `duckdb` profile on any other file still
refuses, and the message names the profile's path.
