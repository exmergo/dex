**Schedule derivation scales to long chains and large schema files.** A chain
of about 600 undeclared models made `transform plan` fail with a
`RecursionError` and store nothing; the trigger walk now runs on an explicit
stack, so a chain of thousands of models derives with the same triggers. Each
model's declarations were read by parsing the shared schema file again, so
one file of N models was parsed N times; it is now parsed once and indexed.
