**A bare BigQuery allowlist dataset takes the project the connection
resolves.** With `datasets: [raw]` and no `bigquery.project`, a source in
`raw` was reported `outside_allowlist` and left out of the generated tests'
price and the probe price where the project came from the environment
(`GOOGLE_CLOUD_PROJECT`), the ADC default or a dbt profile. The bare entry is
now qualified with that resolved project, read without opening a connection,
so the source is priced and a source in another dataset stays
`outside_allowlist`. Where no project resolves, the reason says so and
nothing is read: a bare dataset never matches an arbitrary project.
