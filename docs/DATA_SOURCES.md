# Data sources

All data in this repository is **synthetic**. It is produced by `weir gen` (`crates/weir-telemetry/src/generator.rs`) from a seed, or written by hand (`crates/weir-telemetry/tests/golden/input.ndjson`).

- No external datasets are used or downloaded.
- No employer data, internal resources, proprietary business logic or real device identifiers are used. Device ids (`dev-00042`), gateway ids (`gw-002`), value ranges and sensor names are invented and generic.
- Sensor value ranges are round numbers, chosen so that the validation rules are easy to read. They do not describe any real machine.

To regenerate any input: `weir gen --profile <clean|disorder|faulty> --events N --devices D --seed S --out FILE`. The same seed gives the same bytes on every platform (the generator uses only exactly rounded arithmetic and its own PRNG).
