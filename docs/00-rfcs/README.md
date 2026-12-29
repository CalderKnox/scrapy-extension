# RFCs (Requests for Comments)

**Use an RFC to get agreement on a significant change before building it.**
Lead with the decision, who benefits and the main trade-off. Then compare
alternatives and explain how to roll out the change.

## Contents

_None yet._

| RFC | Title | Status |
| --- | ----- | ------ |

## Writing an RFC

Copy [_template.md](_template.md) to `NNNN-<slug>.md`, numbering sequentially
from `0001`, and fill it in. Add a row to the table above and keep its status
current.

## Lifecycle

`draft → review → accepted / rejected → implemented`

Once an RFC is accepted, move design detail into
[02-design/](../02-design/) and interface contracts into
[03-api/](../03-api/), and record the outcome in
[01-adrs/](../01-adrs/). Do not rewrite accepted RFCs.
