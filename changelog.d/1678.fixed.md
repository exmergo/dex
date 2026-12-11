**The Elementary monitor gate now reads folder-level `+enabled` settings.**
Disabling Elementary only on a folder containing its monitoring models (such
as `models: elementary: edr: +enabled: false` or `data_monitoring`) previously
left the monitor gate reading enabled, writing monitors that would never run.
Dex now walks the folder hierarchy where the monitors' models live and applies
the deepest `+enabled` (or `enabled`) setting, returning `unknown` when a
folder setting cannot be evaluated.
