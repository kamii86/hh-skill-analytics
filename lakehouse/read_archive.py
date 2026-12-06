"""Читает silver и обе версии gold непосредственно из распакованного архива."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
from zipfile import ZipFile

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO


class ArchiveFileIO(PyArrowFileIO):
    def new_input(self, location):
        source = Path(unquote(urlsplit(location).path))
        relative_path = source.relative_to(self.properties["archive_source"])
        return super().new_input(str(Path(self.properties["archive_root"]) / relative_path))


def inspect_archive(path):
    with TemporaryDirectory() as directory, ZipFile(path) as archive:
        root = Path(directory)
        archive.extractall(root)
        guide = archive.read("RESTORE.txt").decode("utf-8").splitlines()[0]
        source = guide[guide.index("/"):]
        catalog = SqlCatalog(
            "lake",
            uri=f"sqlite:///{root / 'catalog.sqlite'}",
            **{
                "py-io-impl": f"{__name__}.ArchiveFileIO",
                "archive_source": source,
                "archive_root": str(root),
            },
        )
        for name in ("silver.vacancies", "gold.skill_stacks"):
            table = catalog.load_table(name)
            for ref, snapshot in sorted(table.refs().items()):
                rows = table.scan(snapshot_id=snapshot.snapshot_id).to_arrow()
                summary = f"{name} {ref}: {rows.num_rows} строк"
                if name == "gold.skill_stacks":
                    medians = rows.num_rows - rows["median_net_rub"].null_count
                    summary += f", опубликовано медиан: {medians}"
                print(summary)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    inspect_archive(parser.parse_args().archive)
