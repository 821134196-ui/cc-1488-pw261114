"""objectcatalog: a two-tier (local-disk hot log + merged cold files) object directory.

Modules
-------
framing   : length-prefixed CRC-protected record frames shared by hot logs and cold files.
model     : constants, exceptions and small dataclasses.
space     : capacity / restart-reserve decisions and fault injection.
manifest  : generationed JSON manifests with an atomic CURRENT pointer and recovery.
catalog   : the Catalog engine: durable puts/deletes, cross-tier point lookup, index build.
compact   : compaction planner/executor with the tombstone-retention rule and exact accounting.
policies  : heat-progression vs delete-density candidate scoring.
build     : deterministic, rerunnable construction script + expected state.
cli       : command line interface.
"""

__version__ = "1.0.0"
