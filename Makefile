# One command per stage. Every target runs sbt once, with the programs in the order the README gives.
# The raw data must be in data/raw first (see data/README.md).

SBT := sbt -batch

.PHONY: help test features stage1 results reproduce check dashboard sar sar-heldout gnn-setup gnn-test gnn gnn-seeds

help:
	@echo "make test        every module's tests (as CI runs them)"
	@echo "make features    ingest, then the account, transaction and graph features"
	@echo "make stage1      the Stage 1 model; writes results/stage1.json"
	@echo "make results     graph features, then Stage 1: the quickest way to refresh the headline numbers"
	@echo "make reproduce   the whole batch pipeline, from the raw files to the live monitor's model"
	@echo "make check       proves the live FeatureEngine matches Spark's features"
	@echo "make dashboard   the live dashboard, on http://127.0.0.1:8090"
	@echo "make sar         SAR narratives from a free local model (Ollama), fact-checked; writes results/sar.json"
	@echo "make sar-heldout SAR drafts on LI-Small cases the prompt was never tuned on; writes results/sar-heldout.json"
	@echo "make gnn-setup   a Python environment for the GNN baseline, in gnn/.venv"
	@echo "make gnn-test    the GNN module's tests"
	@echo "make gnn         trains the GNN baselines against Stage 1; writes results/gnn.json (about 75 minutes)"
	@echo "make gnn-seeds   the GNN and its no-graph twin on 5 more seeds, compared with Stage 1 on the same resamples (about 2 hours)"

test:
	$(SBT) test

features:
	$(SBT) "batch/runMain aml.batch.IngestMain" \
	       "batch/runMain aml.batch.FeaturesMain" \
	       "batch/runMain aml.batch.GraphFeaturesMain"

stage1:
	$(SBT) "batch/runMain aml.batch.Stage1Main"

results:
	$(SBT) "batch/runMain aml.batch.GraphFeaturesMain" \
	       "batch/runMain aml.batch.Stage1Main"

reproduce:
	$(SBT) "batch/runMain aml.batch.IngestMain" \
	       "batch/runMain aml.batch.FeaturesMain" \
	       "batch/runMain aml.batch.GraphFeaturesMain" \
	       "batch/runMain aml.batch.Stage1Main" \
	       "batch/runMain aml.batch.RulesMain" \
	       "batch/runMain aml.batch.ReasonsMain" \
	       "batch/runMain aml.batch.Stage2Main" \
	       "batch/runMain aml.batch.CasesMain" \
	       "batch/runMain aml.batch.EllipticMain" \
	       "batch/runMain aml.batch.EllipticModelMain" \
	       "batch/runMain aml.batch.RobustnessMain" \
	       "batch/runMain aml.batch.ModelExportMain" \
	       "batch/runMain aml.batch.ReplayExportMain" \
	       "batch/runMain aml.batch.FeatureEngineCheckMain"

check:
	$(SBT) "batch/runMain aml.batch.FeatureEngineCheckMain"

dashboard:
	$(SBT) "monitor/runMain aml.monitor.LiveDashboard"

sar:
	$(SBT) "monitor/runMain aml.monitor.SarEvalMain"

sar-heldout:
	$(SBT) "batch/runMain aml.batch.TransferMain" "batch/runMain aml.batch.ReplayExportMain LI-Small" \
	  "monitor/runMain aml.monitor.SarEvalMain --replay data/replay/LI-Small --sample 100 --out results/sar-heldout.json"

GNN_PY := gnn/.venv/bin/python

gnn-setup:
	python3 -m venv gnn/.venv
	$(GNN_PY) -m pip install --upgrade pip
	$(GNN_PY) -m pip install -e "gnn[test]"

gnn-test:
	cd gnn && .venv/bin/python -m pytest -q

gnn:
	PYTHONPATH=gnn $(GNN_PY) -m aml_gnn.train

gnn-seeds:
	PYTHONPATH=gnn $(GNN_PY) -m aml_gnn.seeds
