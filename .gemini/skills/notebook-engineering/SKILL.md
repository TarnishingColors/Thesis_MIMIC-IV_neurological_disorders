
## Token-efficient notebook inspection

### Fundamental rule
Never read an entire notebook by default.

Inspect only the cells relevant to the current task.

### Initial inspection
When opening an unfamiliar notebook:

1. Read notebook metadata.
2. Use `python tools/notebook_inspect.py ml/<notebook_name>.ipynb` command to get the structure of notebook.
2. Extract cell indices and cell types.
3. Extract short previews of code cells.
4. Extract markdown headings.
5. Ignore cell outputs by default.
6. Identify relevant cells before reading their complete contents.

### Selective inspection

- Read only the cells needed for the task.
- Avoid repeatedly reading unchanged cells.
- Refer to cells by index and purpose.
- Request full cell contents only when necessary.
- Inspect neighboring cells only to understand dependencies.

### Outputs

Never load large notebook outputs unless explicitly needed.

Ignore by default:

- DataFrame previews.
- Long training logs.
- Repeated warnings.
- Base64 image data.
- Embedded images.
- Large HTML outputs.
- Repeated execution results.

For result analysis, extract only relevant metrics, summaries and plots.

### Notebook summaries

For large notebooks, create a compact notebook map containing:

- Notebook purpose.
- Section headings.
- Cell index ranges.
- Important functions and classes.
- Data dependencies.
- Model architecture.
- Training configuration.
- Evaluation locations.
- Important outputs.

Reuse this summary instead of rereading the notebook.

### Modifications

Before editing:

1. Identify the exact cells to change.
2. Inspect their dependencies.
3. Modify only necessary cells.
4. Preserve unrelated cells and outputs.
5. Validate the modified notebook.

Never regenerate the entire notebook unnecessarily.

### Communication

Report notebook findings concisely.

Do not reproduce large sections of code unless requested.
