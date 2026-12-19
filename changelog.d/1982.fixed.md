**An orchestration edit whose path passes through a link is refused as a link,
whatever the folder behind it holds.** The check for a name spelled otherwise
than on disk (#1942) listed each folder on an `orchestration_yml` edit's path,
and a folder reached through a symbolic link or a junction was listed too, before
the link was refused. A path through a link to a folder outside the checkout got
the alias refusal or "cannot be listed" when that folder held a name the disk
reads as the edit's, or could not be listed. The check now stops at the link and
lists nothing behind it, so the path gets the link refusal in every case. Paths
with no link on them are refused as before.
