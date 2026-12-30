**Ctrl-C twice during `transform init` leaves nothing half-made behind.**
Interrupting the write between creating a folder or file and recording it
could leave that folder or file in place, and a second Ctrl-C while the
rollback ran could stop it part way, leaving the rest of the scaffold
behind. Each folder and file is now recorded before it is created, so the
rollback knows everything the write made, and a second interrupt during the
rollback is held off until it finishes. The first interrupt is still the
one raised, with a note that the second arrived. Anything that existed
before the init, or that another process made in the meantime, is kept as
before.
