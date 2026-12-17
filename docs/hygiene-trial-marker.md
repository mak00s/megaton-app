# Keyed hygiene trial marker

This file exists for the keyed hygiene rollout trial "Synthetic HMAC identifier".
It contains one invented identifier from the synthetic `ci` trial set:
synthetictrialalpha

The keyed `main` push scan is expected to fail while the synthetic `ci` set is
installed. Production data replaces that set in a later data-only PR, after
which this invented word no longer matches any denylist entry.
