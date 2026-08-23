import { useEffect, useState } from "react";
import {
  Activity,
  ArrowRight,
  Check,
  ChevronDown,
  CircleHelp,
  Database,
  FileJson,
  Gauge,
  HardDrive,
  Play,
  Radio,
  RefreshCw,
  ShieldCheck,
  Table2,
  Waves,
  X,
} from "lucide-react";
import "./styles.css";

type SourceType = "postgres" | "files" | "object_storage" | "kafka";
type Mode = "cdc" | "incremental" | "streaming" | "snapshot";
type Source = {
  type: SourceType;
  name: string;
  object: string;
  has_cdc: boolean;
  has_watermark: boolean;
  continuous: boolean;
};
type Dataset = {
  name: string;
  source: Source;
  ingestion_mode: Mode;
  primary_keys: string[];
  sequence_column: string | null;
  bronze_table: string;
  silver_table: string;
  quarantine_table: string;
  quality_rules: Record<string, unknown>[];
};
type Run = {
  run_id: string;
  status: string;
  records_read: number;
  records_written: number;
  records_rejected: number;
  duration_seconds: number;
  quality: {
    null_percent: number;
    duplicates: number;
    schema_failures: number;
    rule_failures: number;
  };
};

const API = "http://localhost:8000/api";
const sourceOptions: { type: SourceType; label: string; detail: string }[] = [
  { type: "postgres", label: "PostgreSQL", detail: "Database connection" },
  { type: "files", label: "Files", detail: "CSV, JSON, Parquet" },
  { type: "object_storage", label: "Object storage", detail: "ADLS or S3" },
  { type: "kafka", label: "Kafka", detail: "Event stream" },
];
const demoDataset: Dataset = {
  name: "customers",
  source: {
    type: "postgres",
    name: "postgres_dev",
    object: "public.customers",
    has_cdc: true,
    has_watermark: true,
    continuous: false,
  },
  ingestion_mode: "cdc",
  primary_keys: ["customer_id"],
  sequence_column: "updated_at",
  bronze_table: "platform.bronze.customers",
  silver_table: "platform.silver.customers",
  quarantine_table: "platform.quarantine.customers",
  quality_rules: [],
};
const demoRun: Run = {
  run_id: "run_8f3c1a2d",
  status: "completed",
  records_read: 12840,
  records_written: 12694,
  records_rejected: 146,
  duration_seconds: 42,
  quality: {
    null_percent: 0.8,
    duplicates: 37,
    schema_failures: 0,
    rule_failures: 109,
  },
};

function iconFor(type: SourceType) {
  return type === "postgres" ? (
    <Database size={19} />
  ) : type === "files" ? (
    <FileJson size={19} />
  ) : type === "object_storage" ? (
    <HardDrive size={19} />
  ) : (
    <Radio size={19} />
  );
}
function formatNumber(value: number) {
  return value.toLocaleString("en-US");
}

export default function App() {
  const [sourceType, setSourceType] = useState<SourceType>("postgres");
  const [source, setSource] = useState<Source>({ ...demoDataset.source });
  const [dataset, setDataset] = useState<Dataset>(demoDataset);
  const [run, setRun] = useState<Run>(demoRun);
  const [recommendation, setRecommendation] = useState<{
    mode: Mode;
    reason: string;
    confidence: number;
  }>({
    mode: "cdc",
    reason: "Change data capture preserves inserts, updates, and deletes.",
    confidence: 0.94,
  });
  const [isRunning, setIsRunning] = useState(false);
  const [notice, setNotice] = useState("");

  useEffect(() => {
    void loadData();
  }, []);

  async function loadData() {
    try {
      const response = await fetch(`${API}/datasets`);
      if (response.ok) setDataset((await response.json())[0]);
    } catch {
      /* Demo data keeps the console useful without the API. */
    }
  }

  async function getRecommendation() {
    setNotice("Analyzing source signals...");
    try {
      const response = await fetch(`${API}/recommend`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(source),
      });
      if (response.ok) setRecommendation(await response.json());
    } catch {
      const mode =
        source.continuous || source.type === "kafka"
          ? "streaming"
          : source.has_cdc
            ? "cdc"
            : source.has_watermark
              ? "incremental"
              : "snapshot";
      setRecommendation({
        mode,
        reason:
          mode === "streaming"
            ? "Continuous events need a low-latency stream."
            : mode === "cdc"
              ? "Change data capture preserves inserts, updates, and deletes."
              : mode === "incremental"
                ? "A reliable watermark makes incremental loads efficient."
                : "No reliable change signal was found, so use periodic snapshots.",
        confidence: 0.9,
      });
    }
    setNotice("Recommendation ready");
  }

  async function onboard() {
    setNotice("Creating dataset configuration...");
    try {
      const response = await fetch(`${API}/onboard`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ source, confirmed: true }),
      });
      if (response.ok) setDataset(await response.json());
    } catch {
      setDataset({
        ...demoDataset,
        source,
        ingestion_mode: recommendation.mode,
        name: source.object.split("/").pop()?.split(".")[0] || "new_dataset",
      });
    }
    setNotice("Configuration saved");
  }

  async function runPipeline() {
    setIsRunning(true);
    setNotice("Running Bronze to Silver checks...");
    try {
      const response = await fetch(`${API}/datasets/${dataset.name}/run`, {
        method: "POST",
      });
      if (response.ok) setRun(await response.json());
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 700));
    }
    setIsRunning(false);
    setNotice("Pipeline completed");
  }

  const updateSource = (field: keyof Source, value: string | boolean) =>
    setSource((current) => ({ ...current, [field]: value }));
  const modeLabel =
    recommendation.mode === "cdc"
      ? "CDC"
      : recommendation.mode === "incremental"
        ? "Incremental"
        : recommendation.mode[0].toUpperCase() + recommendation.mode.slice(1);

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">
            <Waves size={21} />
          </div>
          <div>
            <strong>medallion</strong>
            <span>control plane</span>
          </div>
        </div>
        <div className="workspace-switcher">
          <span className="eyebrow">WORKSPACE</span>
          <button>
            production / dev <ChevronDown size={15} />
          </button>
        </div>
        <nav>
          <a className="active">
            <Gauge size={18} />
            Overview
          </a>
          <a>
            <Table2 size={18} />
            Datasets<span className="nav-count">1</span>
          </a>
          <a>
            <Activity size={18} />
            Pipeline runs
          </a>
          <a>
            <ShieldCheck size={18} />
            Quality rules
          </a>
        </nav>
        <div className="sidebar-bottom">
          <div className="system-status">
            <span className="pulse" />
            All systems operational
          </div>
          <div className="user-chip">
            <div className="avatar">AM</div>
            <div>
              <strong>Alex Morgan</strong>
              <small>Data platform</small>
            </div>
            <CircleHelp size={17} />
          </div>
        </div>
      </aside>
      <main className="main-content">
        <header className="topbar">
          <div>
            <span className="breadcrumb">PLATFORM / OVERVIEW</span>
            <h1>
              Good morning, Alex <span className="wave">↗</span>
            </h1>
          </div>
          <div className="top-actions">
            <span className="api-status">
              <span className="dot" /> API connected
            </span>
            <button
              className="icon-button"
              title="Refresh data"
              onClick={() => void loadData()}
            >
              <RefreshCw size={17} />
            </button>
          </div>
        </header>
        <section className="intro-row">
          <div>
            <h2>Data operations</h2>
            <p>
              Onboard sources, govern quality, and move trusted data downstream.
            </p>
          </div>
          <button
            className="primary-button"
            onClick={() =>
              document
                .getElementById("discover")
                ?.scrollIntoView({ behavior: "smooth" })
            }
          >
            <span>+</span> Add source
          </button>
        </section>
        <section className="stats-grid">
          <div className="stat-card accent">
            <div className="stat-top">
              <span>Active datasets</span>
              <Table2 size={18} />
            </div>
            <strong>01</strong>
            <small>
              <b className="green-text">+1</b> this week
            </small>
          </div>
          <div className="stat-card">
            <div className="stat-top">
              <span>Records processed</span>
              <Activity size={18} />
            </div>
            <strong>{formatNumber(run.records_written)}</strong>
            <small>Across all pipelines</small>
          </div>
          <div className="stat-card">
            <div className="stat-top">
              <span>Quality score</span>
              <ShieldCheck size={18} />
            </div>
            <strong>
              98.7<span className="percent">%</span>
            </strong>
            <small>
              <b className="green-text">+0.4%</b> vs last run
            </small>
          </div>
          <div className="stat-card warning">
            <div className="stat-top">
              <span>Quarantined</span>
              <span className="warning-dot" />
            </div>
            <strong>{run.records_rejected}</strong>
            <small>Needs attention</small>
          </div>
        </section>
        <div className="content-grid">
          <section className="panel onboarding" id="discover">
            <div className="panel-heading">
              <div>
                <span className="section-kicker">01 / SOURCE DISCOVERY</span>
                <h3>Bring a dataset into the platform</h3>
              </div>
              <span className="step-status">In progress</span>
            </div>
            <div className="step-line">
              <span className="active-line" />
            </div>
            <div className="source-picker">
              <label>What are you connecting?</label>
              <div className="source-options">
                {sourceOptions.map((option) => (
                  <button
                    key={option.type}
                    className={
                      sourceType === option.type
                        ? "source-option selected"
                        : "source-option"
                    }
                    onClick={() => {
                      setSourceType(option.type);
                      updateSource("type", option.type);
                    }}
                  >
                    {iconFor(option.type)}
                    <span>
                      <b>{option.label}</b>
                      <small>{option.detail}</small>
                    </span>
                    {sourceType === option.type && (
                      <Check className="check" size={17} />
                    )}
                  </button>
                ))}
              </div>
            </div>
            <div className="form-grid">
              <label>
                Connection name
                <input
                  value={source.name}
                  onChange={(event) => updateSource("name", event.target.value)}
                />
              </label>
              <label>
                Source object
                <input
                  value={source.object}
                  onChange={(event) =>
                    updateSource("object", event.target.value)
                  }
                />
              </label>
            </div>
            <div className="signal-row">
              <label className="toggle-row">
                <input
                  type="checkbox"
                  checked={source.has_cdc}
                  onChange={(event) =>
                    updateSource("has_cdc", event.target.checked)
                  }
                />
                <span className="toggle" />
                CDC available
              </label>
              <label className="toggle-row">
                <input
                  type="checkbox"
                  checked={source.has_watermark}
                  onChange={(event) =>
                    updateSource("has_watermark", event.target.checked)
                  }
                />
                <span className="toggle" />
                Reliable watermark
              </label>
              <label className="toggle-row">
                <input
                  type="checkbox"
                  checked={source.continuous}
                  onChange={(event) =>
                    updateSource("continuous", event.target.checked)
                  }
                />
                <span className="toggle" />
                Continuous events
              </label>
            </div>
            <div className="action-row">
              <button
                className="secondary-button"
                onClick={() => void getRecommendation()}
              >
                Recommend ingestion <ArrowRight size={16} />
              </button>
              {notice && (
                <span className="notice">
                  <span className="dot" />
                  {notice}
                </span>
              )}
            </div>
          </section>
          <section className="panel recommendation">
            <div className="panel-heading">
              <div>
                <span className="section-kicker">02 / INGESTION METHOD</span>
                <h3>Recommended path</h3>
              </div>
              <span className="confidence">
                {Math.round(recommendation.confidence * 100)}% match
              </span>
            </div>
            <div className="recommendation-main">
              <div className="method-icon">
                <Waves size={25} />
              </div>
              <div>
                <span className="method-label">Best fit for this source</span>
                <strong>{modeLabel}</strong>
                <p>{recommendation.reason}</p>
              </div>
            </div>
            <div className="method-route">
              <div className="route-node">
                <span className="route-dot source-dot" />
                <small>Source</small>
              </div>
              <div className="route-line active" />
              <div className="route-node">
                <span className="route-dot bronze-dot" />
                <small>Bronze</small>
              </div>
              <div className="route-line active" />
              <div className="route-node">
                <span className="route-dot silver-dot" />
                <small>Silver</small>
              </div>
              <div className="route-line" />
              <div className="route-node">
                <span className="route-dot gold-dot" />
                <small>Gold</small>
              </div>
            </div>
            <button className="confirm-button" onClick={() => void onboard()}>
              <Check size={17} /> Confirm and create config
            </button>
            <p className="config-hint">
              You can edit this configuration after creation.
            </p>
          </section>
        </div>
        <section className="panel pipeline-panel">
          <div className="panel-heading">
            <div>
              <span className="section-kicker">03 / PIPELINE HEALTH</span>
              <h3>
                {dataset.name}{" "}
                <span className="live-badge">
                  <span className="pulse" /> Live
                </span>
              </h3>
            </div>
            <div className="pipeline-actions">
              <span className="last-run">Last run 4 min ago</span>
              <button
                className="run-button"
                onClick={() => void runPipeline()}
                disabled={isRunning}
              >
                <Play size={15} fill="currentColor" />{" "}
                {isRunning ? "Running..." : "Run pipeline"}
              </button>
            </div>
          </div>
          <div className="layer-flow">
            <div className="layer completed">
              <div className="layer-icon bronze">
                <HardDrive size={19} />
              </div>
              <div>
                <span>BRONZE</span>
                <strong>Raw landing</strong>
                <small>{formatNumber(run.records_read)} records</small>
              </div>
              <Check className="layer-check" size={18} />
            </div>
            <ArrowRight className="flow-arrow" size={19} />
            <div className="layer completed">
              <div className="layer-icon silver">
                <ShieldCheck size={19} />
              </div>
              <div>
                <span>SILVER</span>
                <strong>Validated</strong>
                <small>{formatNumber(run.records_written)} records</small>
              </div>
              <Check className="layer-check" size={18} />
            </div>
            <ArrowRight className="flow-arrow" size={19} />
            <div className="layer warning-layer">
              <div className="layer-icon quarantine">
                <X size={19} />
              </div>
              <div>
                <span>QUARANTINE</span>
                <strong>Needs review</strong>
                <small>{formatNumber(run.records_rejected)} records</small>
              </div>
              <span className="layer-alert">!</span>
            </div>
            <ArrowRight className="flow-arrow" size={19} />
            <div className="layer muted-layer">
              <div className="layer-icon gold">
                <Table2 size={19} />
              </div>
              <div>
                <span>GOLD</span>
                <strong>Business ready</strong>
                <small>Awaiting promotion</small>
              </div>
            </div>
          </div>
          <div className="quality-strip">
            <div>
              <span>QUALITY CHECKS</span>
              <strong>
                <b>12</b> passed <i /> <b className="amber-text">2</b> warnings
              </strong>
            </div>
            <div className="quality-bar">
              <span style={{ width: "96%" }} />
            </div>
            <small>96% healthy</small>
          </div>
        </section>
        <footer>
          <span>
            Medallion Control Plane <b>v0.1.0</b>
          </span>
          <span>Last synced just now</span>
        </footer>
      </main>
    </div>
  );
}
