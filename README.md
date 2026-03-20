# Engineering Backup Test 1 — Production Systems Diagnostic Analysis

## Overview

This project analyzes six production system datasets to diagnose failures across distributed microservice architectures. Each section targets a specific engineering diagnostic capability:

| Section | Analysis                               | Dataset                                       |
| ------- | -------------------------------------- | --------------------------------------------- |
| 1       | Production Failure Investigation       | `01_production_failure_logs.csv`              |
| 2       | Dependency & Deployment Analysis       | `02_dependency_graph_250services.csv`         |
| 3       | Distributed Transaction Reconstruction | `03_distributed_transactions_2000records.csv` |
| 4       | Event Stream Analysis                  | `04_event_stream_2000events.csv`              |
| 5       | Data Consistency Investigation         | `05_data_consistency_800records.csv`          |
| 6       | Deployment Pipeline Failure Analysis   | `06_release_pipeline_logs.csv`                |

## Prerequisites

- **Python 3.7+** (standard library only — no external packages required)

## Project Structure

```
Backup Test 1/
├── engineering_backup_test_1/
│   ├── engineering_diagnostic_analysis.py   # Main analysis script
│   ├── dataset/                             # Input CSV datasets
│   │   ├── 01_production_failure_logs.csv
│   │   ├── 02_dependency_graph_250services.csv
│   │   ├── 03_distributed_transactions_2000records.csv
│   │   ├── 04_event_stream_2000events.csv
│   │   ├── 05_data_consistency_800records.csv
│   │   └── 06_release_pipeline_logs.csv
│   └── output/                              # Analysis deliverables
│       ├── Output_Template.txt              # Results written here automatically
│       └── Engineering_Diagnostic_Analysis_Narrative.docx
└── spec/
    └── backuptest1Engineering Writing sample.pdf
```

## How to Run

First, navigate to the script directory:

```bash
cd "Backup Test 1/engineering_backup_test_1"
```

### Run All Sections (Default)

Runs all 6 sections and writes the combined results to `dataset/Output_Template.txt`:

```bash
python engineering_diagnostic_analysis.py
```

or explicitly:

```bash
python engineering_diagnostic_analysis.py --all
```

### Run a Single Section

Run only one specific section (1–6):

```bash
# Section 1: Production Failure Investigation
python engineering_diagnostic_analysis.py --section 1

# Section 2: Dependency & Deployment Analysis
python engineering_diagnostic_analysis.py --section 2

# Section 3: Distributed Transaction Reconstruction
python engineering_diagnostic_analysis.py --section 3

# Section 4: Event Stream Analysis
python engineering_diagnostic_analysis.py --section 4

# Section 5: Data Consistency Investigation
python engineering_diagnostic_analysis.py --section 5

# Section 6: Deployment Pipeline Failure Analysis
python engineering_diagnostic_analysis.py --section 6
```

### Run Multiple Specific Sections

Run any combination of sections:

```bash
# Run Sections 1, 3, and 5
python engineering_diagnostic_analysis.py --section 1 3 5

# Run Sections 2 and 6
python engineering_diagnostic_analysis.py --section 2 6
```

### Show Help

```bash
python engineering_diagnostic_analysis.py --help
```

## Output

The script produces two types of output:

1. **Console (stdout)** — Detailed diagnostic analysis with intermediate findings, counts, and step-by-step reasoning for each section.

2. **`output/Output_Template.txt`** — Concise answers in the required submission format. This file is overwritten each time the script runs.

3. **`output/Engineering_Diagnostic_Analysis_Narrative.docx`** — Comprehensive narrative report with detailed analysis, methodology, and engineering implications for each section.
