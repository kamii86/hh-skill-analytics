from pathlib import Path
import nbformat
from nbclient import NotebookClient

path = Path(__file__).resolve().with_name("rk1_spark_pairs.ipynb")
notebook = nbformat.read(path, as_version=4)
client = NotebookClient(
    notebook, kernel_name="hh-rk1", timeout=600,
    resources={"metadata": {"path": str(path.parent)}},
)

try:
    client.execute()
finally:
    nbformat.validate(notebook)
    nbformat.write(notebook, path)

print("Готово:", path)
print((path.parent / "answers.md").read_text(encoding="utf-8"))
