"""The write path, checked against a model of its documentation.

Each check writes a small weevr project, runs it through the public ``Context`` API and
compares the target table with what the docs say it should hold. Nothing here imports
``weevr.engine`` or ``weevr.operations``: the checks must keep judging the write path
while its internals change.

The Spark checks carry the ``differential`` marker and run on their own::

    uv run pytest -o addopts= -m differential tests/assurance/write_path -n 4
"""
