The docs are available at <https://www.opencost.io/docs/> with additional source at <https://github.com/opencost/opencost-website/>.

All documentation in this repository is made available by the CNCF under the [Creative Commons Attribution 4.0 International License](https://creativecommons.org/licenses/by/4.0/).

## Idle costs in scheduled CSV exports

When `EXPORT_CSV_FILE` is set, `EXPORT_CSV_IDLE_MODE` controls how the scheduled export handles idle costs:

- `exclude` (default) omits idle costs.
- `separate` exports idle costs as separate rows with `__idle__` in the `Container` column.
- `share` distributes idle costs using the allocation API's weighted sharing rules. Any idle cost that cannot be shared remains in an idle row.

The setting applies to newly exported days. To regenerate past days with a different mode, configure a new export file path. The available history depends on data retention.
