codespell:
	codespell -w $(shell git ls-files ':!streamflow/cwl/antlr')

codespell-check:
	codespell $(shell git ls-files ':!streamflow/cwl/antlr')

coverage.xml: testcov
	coverage xml

coverage-report: testcov
	coverage report

format:
	ruff check --fix streamflow tests docs/source/conf.py docs/tests scripts/*.py
	black --target-version py311 streamflow tests docs/source/conf.py docs/tests scripts/*.py

format-check:
	ruff check streamflow tests docs/source/conf.py docs/tests scripts/*.py
	black --target-version py311 --diff --check streamflow tests docs/source/conf.py docs/tests scripts/*.py

pyupgrade:
	pyupgrade --py3-only --py311-plus $(shell git ls-files '*.py' ':!streamflow/cwl/antlr')

test:
	python -m pytest -rs ${PYTEST_EXTRA}

testcov:
	python -m pytest -rs --cov --junitxml=junit.xml -o junit_family=legacy --cov-report= ${PYTEST_EXTRA}

typing:
	mypy streamflow tests docs/source/conf.py docs/tests
