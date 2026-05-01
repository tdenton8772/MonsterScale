#!/usr/bin/env python3
"""
Dash UI for IoT Device Monitoring

Shows latest state of all devices with real-time updates.
"""

import os
import re
import sys
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional

import requests

import dash
from dash import dcc, html, dash_table, no_update, ctx
from dash.dependencies import Input, Output, State, ALL
import plotly.graph_objs as go
from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider
from dotenv import load_dotenv

load_dotenv()

# ScyllaDB connection
scylla_hosts = os.getenv('SCYLLA_HOSTS').split(',')
scylla_port = int(os.getenv('SCYLLA_PORT', '19042'))
scylla_username = os.getenv('SCYLLA_USERNAME')
scylla_password = os.getenv('SCYLLA_PASSWORD')
scylla_keyspace = os.getenv('SCYLLA_KEYSPACE', 'iot_monitoring')

# Connect to ScyllaDB
auth_provider = PlainTextAuthProvider(
    username=scylla_username,
    password=scylla_password
)

cluster = Cluster(
    scylla_hosts,
    port=scylla_port,
    auth_provider=auth_provider
)

session = cluster.connect(scylla_keyspace)

# Producer control API (anomaly injection)
PRODUCER_API = os.getenv('PRODUCER_API', 'http://localhost:8051')

# Ollama configuration
OLLAMA_BASE_URL = os.getenv('OLLAMA_BASE_URL', 'http://localhost:11434')
OLLAMA_MODEL = os.getenv('OLLAMA_MODEL', 'llama2')
EMBEDDINGS_MODEL = os.getenv('EMBEDDINGS_MODEL', 'all-minilm:l6-v2')


def get_ollama_status() -> Dict:
    """Query Ollama API for version, running models, and health."""
    status = {
        'healthy': False,
        'version': None,
        'running_models': [],
        'embedding_model_loaded': False,
    }
    try:
        # Version
        resp = requests.get(f'{OLLAMA_BASE_URL}/api/version', timeout=2)
        if resp.ok:
            status['version'] = resp.json().get('version')
            status['healthy'] = True

        # Running models (ps)
        resp = requests.get(f'{OLLAMA_BASE_URL}/api/ps', timeout=2)
        if resp.ok:
            models = resp.json().get('models', [])
            for m in models:
                name = m.get('name', m.get('model', ''))
                size_bytes = m.get('size', 0)
                size_gb = size_bytes / (1024 ** 3) if size_bytes else 0
                vram_bytes = m.get('size_vram', 0)
                vram_gb = vram_bytes / (1024 ** 3) if vram_bytes else 0
                status['running_models'].append({
                    'name': name,
                    'size_gb': size_gb,
                    'vram_gb': vram_gb,
                    'expires_at': m.get('expires_at', ''),
                })
                if EMBEDDINGS_MODEL in name:
                    status['embedding_model_loaded'] = True
    except requests.exceptions.ConnectionError:
        pass
    except Exception as e:
        print(f"Error querying Ollama: {e}")
    return status


# Cloudflare tunnel status helpers
TUNNEL_FILES = {
    'dashboard': {
        'pid': os.path.expanduser('~/.dashboard_tunnel.pid'),
        'log': os.path.expanduser('~/.dashboard_tunnel.log'),
    },
    'rag': {
        'pid': os.path.expanduser('~/.rag_tunnel.pid'),
        'log': os.path.expanduser('~/.rag_tunnel.log'),
    },
    'ollama': {
        'pid': os.path.expanduser('~/.ollama_tunnel.pid'),
        'log': os.path.expanduser('~/.ollama_tunnel.log'),
    },
}


def get_tunnel_status(name: str) -> Dict:
    """Check if a Cloudflare tunnel is running and extract its URL."""
    files = TUNNEL_FILES.get(name, {})
    pid_file = files.get('pid', '')
    log_file = files.get('log', '')
    status = {'running': False, 'url': None, 'pid': None}

    if not pid_file or not os.path.isfile(pid_file):
        return status

    try:
        with open(pid_file) as f:
            pid = int(f.read().strip())
        # Check if process is alive
        os.kill(pid, 0)
        status['running'] = True
        status['pid'] = pid
    except (OSError, ValueError):
        return status

    # Extract URL from log
    if os.path.isfile(log_file):
        try:
            with open(log_file) as f:
                content = f.read()
            m = re.search(r'https://[-a-zA-Z0-9]*\.trycloudflare\.com', content)
            if m:
                status['url'] = m.group(0)
        except Exception:
            pass

    return status


# RTU anomaly types (matches pipeline/kafka_producer.py ANOMALY_TYPES)
# Ordered by demo impact: subtle anomalies first (vector/fingerprint only),
# then progressively more obvious ones that also trigger rules.
RTU_ANOMALY_OPTIONS = [
    {'label': 'Sensor Drift (+15°F)  —  Vector + Fingerprint only', 'value': 'sensor_drift'},
    {'label': 'Dirty Filter  —  Vector + Fingerprint only', 'value': 'dirty_filter'},
    {'label': 'Economizer Stuck  —  subtle, may take time', 'value': 'economizer_stuck'},
    {'label': 'Fan Failure  —  borderline Rules + Vector + Fingerprint', 'value': 'fan_failure'},
    {'label': 'Compressor Failure  —  triggers ALL paths', 'value': 'compressor_failure'},
]

# Prepare queries
query_latest_snapshots = session.prepare("""
    SELECT device_id, snapshot_time, device_type, location, building_id, 
           metrics, anomaly_score, is_anomalous
    FROM device_state_snapshots
    PER PARTITION LIMIT 1
""")

# Initialize Dash app
app = dash.Dash(
    __name__,
    update_title=None,  # Disable "Updating..." title
    meta_tags=[
        {"name": "viewport", "content": "width=device-width, initial-scale=1"}
    ]
)

app.title = "IoT Device Monitor"

# App layout
app.layout = html.Div([
    # Header
    html.Div([
        html.H1("🏭 IoT Device Monitor", style={'margin': '0', 'color': '#2c3e50'}),
        html.P("Real-time HVAC equipment monitoring with ScyllaDB Vector Search", 
               style={'margin': '5px 0', 'color': '#7f8c8d'})
    ], style={
        'padding': '20px',
        'backgroundColor': '#ecf0f1',
        'borderBottom': '3px solid #3498db'
    }),
    
    # Infrastructure status bar (Ollama + tunnels)
    html.Div([
        html.Div(id='ollama-status-bar'),
        html.Div(id='tunnel-status-bar', style={'marginTop': '6px'}),
    ], style={
        'padding': '10px 20px',
        'backgroundColor': '#f3e5f5',
        'borderBottom': '1px solid #ce93d8',
    }),

    # Stats bar
    html.Div(id='stats-bar', style={
        'display': 'flex',
        'justifyContent': 'space-around',
        'padding': '20px',
        'backgroundColor': '#ffffff',
        'borderBottom': '1px solid #ddd'
    }),
    
    # Anomaly control panel
    html.Div([
        html.H3("🎛️ Anomaly Injection", style={
            'margin': '0 0 12px 0',
            'color': '#2c3e50',
            'fontSize': '16px',
        }),
        html.Div([
            # Device selector
            html.Div([
                html.Label("Device", style={'fontSize': '12px', 'color': '#7f8c8d', 'marginBottom': '4px'}),
                dcc.Dropdown(
                    id='anomaly-device',
                    options=[{'label': 'RTU-001', 'value': 'RTU-001'}],
                    value='RTU-001',
                    clearable=False,
                    style={'width': '160px'},
                ),
            ]),
            # Anomaly type selector
            html.Div([
                html.Label("Anomaly Type", style={'fontSize': '12px', 'color': '#7f8c8d', 'marginBottom': '4px'}),
                dcc.Dropdown(
                    id='anomaly-type',
                    options=RTU_ANOMALY_OPTIONS,
                    value='sensor_drift',
                    clearable=False,
                    style={'width': '420px'},
                ),
            ]),
            # Buttons
            html.Div([
                html.Button("Inject Anomaly", id='btn-inject', n_clicks=0, style={
                    'backgroundColor': '#e74c3c',
                    'color': 'white',
                    'border': 'none',
                    'padding': '8px 18px',
                    'borderRadius': '4px',
                    'cursor': 'pointer',
                    'fontWeight': 'bold',
                    'marginRight': '8px',
                }),
                html.Button("Clear Anomaly", id='btn-clear', n_clicks=0, style={
                    'backgroundColor': '#27ae60',
                    'color': 'white',
                    'border': 'none',
                    'padding': '8px 18px',
                    'borderRadius': '4px',
                    'cursor': 'pointer',
                    'fontWeight': 'bold',
                }),
            ], style={'display': 'flex', 'alignItems': 'flex-end'}),
            # Status
            html.Div(id='anomaly-status', style={
                'fontSize': '13px',
                'color': '#7f8c8d',
                'display': 'flex',
                'alignItems': 'flex-end',
                'marginLeft': '16px',
            }),
        ], style={
            'display': 'flex',
            'gap': '16px',
            'alignItems': 'flex-end',
            'flexWrap': 'wrap',
        }),
    ], style={
        'padding': '16px 20px',
        'backgroundColor': '#fff8e1',
        'borderBottom': '1px solid #ffe082',
    }),

    # Detection path cards
    html.Div(id='detection-path-cards', style={'padding': '16px 20px'}),

    # Device grid
    html.Div([
        html.H2("📊 Device Status", style={'color': '#2c3e50', 'marginBottom': '20px'}),
        html.Div(id='device-grid')
    ], style={'padding': '20px'}),

    # Device detail section
    html.Div([
        html.H2("🔎 Device Details", style={'color': '#2c3e50', 'margin': '0 0 10px 0'}),
        html.Div([
            html.Div([
                html.Span("Selected: ", style={'color': '#7f8c8d'}),
                html.Strong(id='selected-device-label', children='(click a device card)')
            ]),
            html.Div([
                html.Span("Time Range: ", style={'marginRight': '8px', 'color': '#7f8c8d'}),
                dcc.Dropdown(
                    id='hours-back',
                    options=[
                        {'label': '1 hour', 'value': 1},
                        {'label': '3 hours', 'value': 3},
                        {'label': '6 hours', 'value': 6},
                        {'label': '24 hours', 'value': 24},
                    ],
                    value=6,
                    clearable=False,
                    style={'width': '180px'}
                )
            ], style={'display': 'flex', 'alignItems': 'center', 'gap': '10px'})
        ], style={'display': 'flex', 'justifyContent': 'space-between', 'alignItems': 'center', 'marginBottom': '10px'}),
        html.Div(id='device-metric-graphs')
    ], style={'padding': '20px', 'backgroundColor': '#ffffff', 'borderTop': '1px solid #ddd'}),
    
    # URL location for device selection (most reliable)
    dcc.Location(id='url', refresh=False),
    
    # Auto-refresh
    dcc.Interval(
        id='interval-component',
        interval=5*1000,  # Update every 5 seconds
        n_intervals=0
    )
], style={
    'fontFamily': 'Arial, sans-serif',
    'backgroundColor': '#f8f9fa',
    'minHeight': '100vh'
})


def get_latest_device_states():
    """Query ScyllaDB for latest state of each device."""
    try:
        # Get today's date for querying
        today = datetime.now(timezone.utc).strftime('%Y-%m-%d')
        
        # Query each known device directly
        # Hardcode the devices from our fleet for now
        known_devices = ['RTU-001', 'MAU-001', 'CH-001', 'CT-001', 'AC-001']
        
        devices = []
        for device_id in known_devices:
            try:
                result = session.execute("""
                    SELECT device_id, snapshot_time, device_type, location, building_id,
                           metrics, anomaly_score, is_anomalous
                    FROM device_state_snapshots
                    WHERE device_id = %s AND date = %s
                    ORDER BY snapshot_time DESC
                    LIMIT 1
                """, (device_id, today))
                
                row = result.one()
                if row:
                    devices.append({
                        'device_id': row.device_id,
                        'device_type': row.device_type,
                        'location': row.location,
                        'building_id': row.building_id,
                        'snapshot_time': row.snapshot_time,
                        'metrics': row.metrics,
                        'anomaly_score': row.anomaly_score or 0.0,
                        'is_anomalous': row.is_anomalous or False
                    })
            except Exception as e:
                # Skip devices that don't have data yet
                continue
        
        return devices
    except Exception as e:
        print(f"Error querying devices: {e}")
        import traceback
        traceback.print_exc()
        return []


def get_latest_anomaly_event(device_id: str) -> Optional[Dict]:
    """Query the most recent anomaly_events rows for a device and merge path booleans.

    Paths 1+2 and path 3 are written by separate processes, so we may get two
    rows within the same ~2-minute window.  We OR the path booleans together to
    produce a single merged view.
    """
    try:
        now = datetime.now(timezone.utc)
        today = now.strftime('%Y-%m-%d')
        yesterday = (now - timedelta(days=1)).strftime('%Y-%m-%d')

        rows = []
        for date_str in (today, yesterday):
            result = session.execute(
                """
                SELECT detected_at, anomaly_score, anomaly_type,
                       path1_rules_triggered, path2_fingerprint_triggered,
                       path3_vector_triggered, detection_details, metrics_snapshot
                FROM anomaly_events
                WHERE device_id = %s AND date = %s
                LIMIT 5
                """,
                (device_id, date_str),
            )
            rows.extend(list(result))
            if rows:
                break  # found data for today, skip yesterday

        if not rows:
            return None

        # Sort newest first
        rows.sort(key=lambda r: r.detected_at, reverse=True)

        # Merge rows within 2 minutes of the newest row
        newest_time = rows[0].detected_at
        if newest_time.tzinfo is None:
            newest_time = newest_time.replace(tzinfo=timezone.utc)
        cutoff = newest_time - timedelta(minutes=2)

        merged = {
            'detected_at': newest_time,
            'path1_rules_triggered': False,
            'path2_fingerprint_triggered': False,
            'path3_vector_triggered': False,
            'detection_details': '',
            'metrics_snapshot': {},
        }
        detail_parts = []
        for row in rows:
            det = row.detected_at
            if det.tzinfo is None:
                det = det.replace(tzinfo=timezone.utc)
            if det < cutoff:
                break
            merged['path1_rules_triggered'] = merged['path1_rules_triggered'] or bool(row.path1_rules_triggered)
            merged['path2_fingerprint_triggered'] = merged['path2_fingerprint_triggered'] or bool(row.path2_fingerprint_triggered)
            merged['path3_vector_triggered'] = merged['path3_vector_triggered'] or bool(row.path3_vector_triggered)
            if row.detection_details:
                detail_parts.append(row.detection_details)
            if row.metrics_snapshot:
                merged['metrics_snapshot'].update(row.metrics_snapshot)

        merged['detection_details'] = ' | '.join(detail_parts)
        return merged
    except Exception as e:
        print(f"Error fetching latest anomaly event for {device_id}: {e}")
        return None


def parse_detection_details(details: str, metrics_snapshot: Dict) -> Dict:
    """Extract key numbers from detection_details text with metrics_snapshot fallback."""
    parsed = {
        'outlier_count': None,
        'similarity_score': None,
        'similar_normal_count': None,
    }

    if details:
        # Path 1: "PATH 1 (Rules): 5 outliers ..."
        m = re.search(r'PATH\s*1[^:]*:\s*(\d+)\s*outlier', details)
        if m:
            parsed['outlier_count'] = int(m.group(1))

        # Path 2: "similarity=0.852" or "similarity_to_profile=0.852"
        m = re.search(r'similarity[_a-z]*=([0-9.]+)', details)
        if m:
            parsed['similarity_score'] = float(m.group(1))

        # Path 3: "Only 2 similar normal snapshots found" or "2 similar snapshots from this device"
        m = re.search(r'(\d+)\s*similar\s*(?:normal\s*)?snapshot', details)
        if m:
            parsed['similar_normal_count'] = int(m.group(1))

    # Fallback to metrics_snapshot
    snap = metrics_snapshot or {}
    if parsed['outlier_count'] is None and 'outlier_count' in snap:
        try:
            parsed['outlier_count'] = int(snap['outlier_count'])
        except (ValueError, TypeError):
            pass
    if parsed['similarity_score'] is None and 'similarity_to_profile' in snap:
        try:
            parsed['similarity_score'] = float(snap['similarity_to_profile'])
        except (ValueError, TypeError):
            pass
    if parsed['similar_normal_count'] is None and 'similar_normal_count' in snap:
        try:
            parsed['similar_normal_count'] = int(snap['similar_normal_count'])
        except (ValueError, TypeError):
            pass

    return parsed


def build_detection_path_cards(latest_event: Optional[Dict]):
    """Build three side-by-side detection-path cards showing which paths fired."""

    # Card definitions
    cards_def = [
        {
            'icon': '📊',
            'title': 'Rules Engine',
            'key': 'path1_rules_triggered',
            'explainer': 'Z-score statistical outlier detection on each metric',
            'scylla_role': 'Stores metric stats in device_profiles',
            'metric_key': 'outlier_count',
            'metric_label': 'Outlier Count',
            'threshold': '\u22654 metrics with Z > 6.0',
            'format': lambda v: str(int(v)) if v is not None else '—',
            'logic_steps': [
                ('Read profile', 'Load mean & stddev per metric from device_profiles (ScyllaDB)'),
                ('Z-score', 'For each metric:  Z = |value − mean| / stddev'),
                ('Flag outliers', 'Metric is an outlier when Z > 6.0'),
                ('Decision', 'Trigger anomaly if ≥ 4 metrics are outliers simultaneously'),
            ],
            'why_it_matters': 'Fast, interpretable — but only catches large deviations. '
                              'Subtle multi-metric drift (e.g. sensor_drift) stays under the Z threshold.',
        },
        {
            'icon': '🔍',
            'title': 'Embedding Similarity',
            'key': 'path2_fingerprint_triggered',
            'explainer': 'Cosine distance between snapshot and profile centroid',
            'scylla_role': 'Stores profile centroid embedding in device_profiles',
            'metric_key': 'similarity_score',
            'metric_label': 'Similarity',
            'threshold': '< 0.93 = anomalous',
            'format': lambda v: f"{v:.3f}" if v is not None else '—',
            'logic_steps': [
                ('Build embedding', 'Normalize each metric to [0,1] using profile min/max → fixed-length vector'),
                ('Load centroid', 'Read the profile centroid embedding from device_profiles (ScyllaDB)'),
                ('Cosine similarity', 'similarity = dot(snapshot, centroid) / (‖snapshot‖ · ‖centroid‖)'),
                ('Decision', 'Trigger if similarity < 0.93 — snapshot deviates from the "normal shape"'),
            ],
            'why_it_matters': 'Captures correlated multi-metric drift that individual Z-scores miss. '
                              'A +15 °F sensor drift shifts the whole embedding away from the centroid.',
        },
        {
            'icon': '🎯',
            'title': 'ScyllaDB Vector Search',
            'key': 'path3_vector_triggered',
            'explainer': 'ANN query finds similar snapshots for this device in history',
            'scylla_role': 'Vector index enables ANN queries at scale',
            'metric_key': 'similar_normal_count',
            'metric_label': 'Similar Snapshots',
            'threshold': '< 5 similar snapshots (cosine >= 0.75)',
            'format': lambda v: str(int(v)) if v is not None else '—',
            'logic_steps': [
                ('Store embeddings', 'Every snapshot\'s embedding is written to device_state_snapshots with a vector column'),
                ('ANN query', 'SELECT … ORDER BY embedding ANN OF %s LIMIT 100 — ScyllaDB vector index (global)'),
                ('Filter neighbors', 'Keep only neighbors that are: same device_id + is_anomalous=false + cosine similarity >= 0.75'),
                ('Decision', 'Trigger if < 5 similar normal same-device snapshots — pattern is uncommon for this device'),
            ],
            'why_it_matters': 'No profile needed — purely data-driven. Even a never-before-seen failure mode '
                              'triggers if it lands far from any historical normal cluster.',
        },
    ]

    parsed = {}
    if latest_event:
        parsed = parse_detection_details(
            latest_event.get('detection_details', ''),
            latest_event.get('metrics_snapshot', {}),
        )

    card_elements = []
    for cdef in cards_def:
        if latest_event is None:
            status = 'NO DATA'
            badge_color = '#95a5a6'
            border_color = '#ddd'
        elif latest_event.get(cdef['key']):
            status = 'TRIGGERED'
            badge_color = '#e74c3c'
            border_color = '#e74c3c'
        else:
            status = 'CLEAR'
            badge_color = '#27ae60'
            border_color = '#27ae60'

        metric_val = parsed.get(cdef['metric_key'])
        display_val = cdef['format'](metric_val)

        card = html.Div([
            # Header row: icon + title + badge
            html.Div([
                html.Span(cdef['icon'], style={'fontSize': '22px', 'marginRight': '8px'}),
                html.Span(cdef['title'], style={
                    'fontWeight': 'bold', 'fontSize': '15px', 'color': '#2c3e50',
                    'flex': '1',
                }),
                html.Span(status, style={
                    'padding': '3px 10px',
                    'borderRadius': '10px',
                    'backgroundColor': badge_color,
                    'color': 'white',
                    'fontSize': '11px',
                    'fontWeight': 'bold',
                }),
            ], style={'display': 'flex', 'alignItems': 'center', 'marginBottom': '8px'}),

            # Explainer
            html.Div(cdef['explainer'], style={
                'fontSize': '12px', 'color': '#7f8c8d', 'marginBottom': '6px',
            }),

            # ScyllaDB role
            html.Div([
                html.Span('ScyllaDB: ', style={'fontWeight': 'bold', 'color': '#2980b9', 'fontSize': '11px'}),
                html.Span(cdef['scylla_role'], style={'fontSize': '11px', 'color': '#2980b9'}),
            ], style={'marginBottom': '12px'}),

            # Key metric value
            html.Div(display_val, style={
                'fontSize': '36px',
                'fontWeight': 'bold',
                'textAlign': 'center',
                'color': badge_color if status == 'TRIGGERED' else '#2c3e50',
                'padding': '8px 0',
            }),

            # Metric label + threshold
            html.Div(cdef['metric_label'], style={
                'textAlign': 'center', 'fontSize': '12px', 'color': '#7f8c8d',
            }),
            html.Div(f"Threshold: {cdef['threshold']}", style={
                'textAlign': 'center', 'fontSize': '11px', 'color': '#95a5a6',
                'marginTop': '4px',
            }),

            # Expandable logic detail
            html.Details([
                html.Summary("How it works", style={
                    'cursor': 'pointer',
                    'fontSize': '12px',
                    'fontWeight': 'bold',
                    'color': '#2980b9',
                    'outline': 'none',
                    'userSelect': 'none',
                }),
                # Numbered steps
                html.Ol([
                    html.Li([
                        html.Span(step_label, style={
                            'fontWeight': 'bold', 'color': '#2c3e50',
                        }),
                        html.Span(f" — {step_desc}", style={'color': '#555'}),
                    ], style={'marginBottom': '6px', 'fontSize': '12px', 'lineHeight': '1.5'})
                    for step_label, step_desc in cdef['logic_steps']
                ], style={
                    'margin': '8px 0 0 0',
                    'paddingLeft': '20px',
                }),
                # Why it matters
                html.Div([
                    html.Span("Why it matters: ", style={
                        'fontWeight': 'bold', 'fontSize': '11px', 'color': '#7f8c8d',
                    }),
                    html.Span(cdef['why_it_matters'], style={
                        'fontSize': '11px', 'color': '#7f8c8d', 'fontStyle': 'italic',
                    }),
                ], style={'marginTop': '8px'}),
            ], style={
                'marginTop': '12px',
                'paddingTop': '10px',
                'borderTop': '1px solid #ecf0f1',
            }),
        ], style={
            'backgroundColor': 'white',
            'padding': '16px',
            'borderRadius': '8px',
            'boxShadow': '0 2px 4px rgba(0,0,0,0.08)',
            'border': f'2px solid {border_color}' if status == 'TRIGGERED' else '1px solid #ddd',
        })
        card_elements.append(card)

    return html.Div(card_elements, style={
        'display': 'grid',
        'gridTemplateColumns': 'repeat(3, 1fr)',
        'gap': '16px',
    })


def format_metric_value(value):
    """Format metric value for display."""
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value)


def create_device_card(device: Dict):
    """Create a card component for a device."""
    # Determine status color
    is_anom = bool(device.get('is_anomalous'))
    status_color = '#e74c3c' if is_anom else '#27ae60'
    status_text = '⚠️ Anomalous' if is_anom else '✓ Normal'

    # Last update text and fallback when no data yet
    now = datetime.now(timezone.utc)
    snapshot_time = device.get('snapshot_time')
    if snapshot_time is None:
        last_update = 'no data yet'
        # Visually gray out when there is no data
        status_color = '#bdc3c7'
        status_text = '⏳ No data yet'
    else:
        if getattr(snapshot_time, 'tzinfo', None) is None:
            snapshot_time = snapshot_time.replace(tzinfo=timezone.utc)
        age_seconds = max(0, int((now - snapshot_time).total_seconds()))
        if age_seconds < 60:
            last_update = f"{age_seconds}s ago"
        elif age_seconds < 3600:
            last_update = f"{age_seconds // 60}m ago"
        else:
            last_update = snapshot_time.strftime('%Y-%m-%d %H:%M:%S UTC')

    # Get key metrics based on device type
    metrics = device.get('metrics') or {}
    key_metrics = []
    
    # Show first 6 most important metrics
    important_metrics = [
        'supply_air_temp', 'return_air_temp', 'outdoor_air_temp',
        'fan_speed', 'power_consumption', 'compressor_status',
        'discharge_pressure', 'motor_current', 'chilled_water_supply_temp',
        'inlet_water_temp', 'outlet_water_temp'
    ]
    
    for metric_name in important_metrics:
        if metric_name in metrics:
            key_metrics.append((metric_name, metrics[metric_name]))
            if len(key_metrics) >= 6:
                break
    
    # If we don't have enough, add others
    if len(key_metrics) < 6:
        for metric_name, value in metrics.items():
            if metric_name not in [m[0] for m in key_metrics]:
                key_metrics.append((metric_name, value))
                if len(key_metrics) >= 6:
                    break
    
    return html.Div([
        # Left: identity + status
        html.Div([
            html.H3(device['device_id'], style={
                'margin': '0', 'fontSize': '18px', 'color': '#2c3e50',
            }),
            html.P(device['device_type'].replace('_', ' ').title(), style={
                'margin': '2px 0 6px 0', 'fontSize': '12px', 'color': '#7f8c8d',
            }),
            html.Span(status_text, style={
                'padding': '4px 12px', 'borderRadius': '12px',
                'backgroundColor': status_color, 'color': 'white',
                'fontSize': '12px', 'fontWeight': 'bold',
            }),
            html.Div([
                html.Span('📍 ', style={'marginRight': '4px'}),
                html.Span(f"{device['location']} ({device['building_id']})", style={
                    'fontSize': '12px', 'color': '#7f8c8d',
                }),
            ], style={'marginTop': '8px'}),
        ], style={
            'minWidth': '150px',
            'paddingRight': '20px',
            'borderRight': '1px solid #ecf0f1',
        }),

        # Center: metrics flowing horizontally
        html.Div([
            html.Div([
                html.Div(metric_name.replace('_', ' ').title(), style={
                    'fontSize': '10px', 'color': '#95a5a6', 'marginBottom': '2px',
                    'whiteSpace': 'nowrap',
                }),
                html.Div(format_metric_value(value), style={
                    'fontSize': '16px', 'fontWeight': 'bold', 'color': '#2c3e50',
                }),
            ], style={
                'padding': '6px 12px',
                'backgroundColor': '#f8f9fa',
                'borderRadius': '4px',
                'textAlign': 'center',
                'minWidth': '90px',
            }) for metric_name, value in key_metrics
        ], style={
            'display': 'flex',
            'flexWrap': 'wrap',
            'gap': '8px',
            'flex': '1',
            'padding': '0 20px',
            'alignItems': 'center',
        }),

        # Right: timestamp + count
        html.Div([
            html.Div(f"🕒 {last_update}", style={
                'fontSize': '11px', 'color': '#95a5a6', 'whiteSpace': 'nowrap',
            }),
            html.Div(f"{len(metrics)} metrics", style={
                'fontSize': '11px', 'color': '#95a5a6', 'marginTop': '4px',
            }),
        ], style={
            'minWidth': '100px',
            'textAlign': 'right',
            'paddingLeft': '20px',
            'borderLeft': '1px solid #ecf0f1',
            'display': 'flex',
            'flexDirection': 'column',
            'justifyContent': 'center',
        }),
    ], id={'type': 'device-card', 'device_id': device['device_id']}, n_clicks=0, style={
        'backgroundColor': 'white',
        'padding': '16px 20px',
        'borderRadius': '8px',
        'boxShadow': '0 2px 4px rgba(0,0,0,0.1)',
        'border': f'2px solid {status_color}' if is_anom else '1px solid #ddd',
        'cursor': 'pointer',
        'display': 'flex',
        'alignItems': 'center',
    })


@app.callback(
    Output('stats-bar', 'children'),
    Input('interval-component', 'n_intervals')
)
def update_stats(n):
    """Update statistics bar."""
    devices = get_latest_device_states()
    
    total_devices = len(devices)
    online_devices = total_devices  # All devices with recent snapshots
    anomalous_devices = sum(1 for d in devices if d['is_anomalous'])
    
    # Get total snapshots count
    try:
        total_snapshots = session.execute(
            "SELECT COUNT(*) FROM device_state_snapshots"
        ).one()[0]
    except:
        total_snapshots = 0
    
    stats = [
        {'label': 'Total Devices', 'value': total_devices, 'icon': '📱', 'color': '#3498db'},
        {'label': 'Online', 'value': online_devices, 'icon': '✓', 'color': '#27ae60'},
        {'label': 'Anomalies', 'value': anomalous_devices, 'icon': '⚠️', 'color': '#e74c3c'},
        {'label': 'Snapshots', 'value': total_snapshots, 'icon': '📊', 'color': '#9b59b6'}
    ]
    
    return [
        html.Div([
            html.Div([
                html.Span(stat['icon'], style={'fontSize': '24px', 'marginRight': '10px'}),
                html.Div([
                    html.Div(stat['value'], style={
                        'fontSize': '28px',
                        'fontWeight': 'bold',
                        'color': stat['color']
                    }),
                    html.Div(stat['label'], style={
                        'fontSize': '12px',
                        'color': '#7f8c8d'
                    })
                ])
            ], style={'display': 'flex', 'alignItems': 'center'})
        ], style={
            'padding': '15px',
            'backgroundColor': '#f8f9fa',
            'borderRadius': '8px',
            'minWidth': '150px'
        }) for stat in stats
    ]


@app.callback(
    Output('device-grid', 'children'),
    Input('interval-component', 'n_intervals')
)
def update_devices(n):
    """Update device grid."""
    devices = get_latest_device_states()
    
    if not devices:
        return html.Div([
            html.P("No devices found. Start the producer and consumer to see data.", style={
                'textAlign': 'center',
                'padding': '40px',
                'color': '#7f8c8d'
            })
        ])
    
    # Create vertical list of device cards
    return html.Div([
        create_device_card(device) for device in sorted(devices, key=lambda d: d['device_id'])
    ], style={
        'display': 'flex',
        'flexDirection': 'column',
        'gap': '12px',
    })


def get_device_history(device_id: str, hours_back: int):
    """Fetch historical snapshots for a device within the last N hours."""
    try:
        now = datetime.now(timezone.utc)
        start_time = now - timedelta(hours=hours_back)
        # Collect dates to query (today and possibly yesterday)
        dates = sorted({start_time.strftime('%Y-%m-%d'), now.strftime('%Y-%m-%d')})
        rows = []
        for date_str in dates:
            # For each date, query snapshots with lower bound when applicable
            if date_str == start_time.strftime('%Y-%m-%d'):
                result = session.execute(
                    """
                    SELECT snapshot_time, device_type, metrics, is_anomalous, anomaly_score
                    FROM device_state_snapshots
                    WHERE device_id = %s AND date = %s AND snapshot_time >= %s
                    ORDER BY snapshot_time ASC
                    """,
                    (device_id, date_str, start_time)
                )
            else:
                result = session.execute(
                    """
                    SELECT snapshot_time, device_type, metrics, is_anomalous, anomaly_score
                    FROM device_state_snapshots
                    WHERE device_id = %s AND date = %s
                    ORDER BY snapshot_time ASC
                    """,
                    (device_id, date_str)
                )
            rows.extend(list(result))
        # Sort by time
        rows.sort(key=lambda r: r.snapshot_time)
        return rows
    except Exception as e:
        print(f"Error fetching history for {device_id}: {e}")
        return []


def get_anomaly_events(device_id: str, hours_back: int):
    """Fetch anomaly events for a device."""
    try:
        now = datetime.now(timezone.utc)
        start_time = now - timedelta(hours=hours_back)
        dates = sorted({start_time.strftime('%Y-%m-%d'), now.strftime('%Y-%m-%d')})
        
        anomalies = []
        for date_str in dates:
            # Query by partition key only - can't filter by detected_at without ALLOW FILTERING
            result = session.execute(
                """
                SELECT detected_at, anomaly_score, anomaly_type, metrics_snapshot,
                       path1_rules_triggered, path2_fingerprint_triggered, path3_vector_triggered, detection_details
                FROM anomaly_events
                WHERE device_id = %s AND date = %s
                """,
                (device_id, date_str)
            )
            # Filter in Python for time range
            for row in result:
                # Handle timezone-aware comparison
                detected = row.detected_at
                if detected.tzinfo is None:
                    detected = detected.replace(tzinfo=timezone.utc)
                if detected >= start_time:
                    anomalies.append(row)
        
        return anomalies
    except Exception as e:
        print(f"Error fetching anomalies for {device_id}: {e}")
        return []


def build_metric_graphs(device_id: str, rows: List[Dict], anomalies: List = None):
    """Create a grid of small line charts for each metric with anomaly markers."""
    if not rows:
        return html.Div("No historical data found.", style={'color': '#7f8c8d'})
    
    # Build time series per metric
    times = [r.snapshot_time for r in rows]
    anomaly_flags = [r.is_anomalous for r in rows]
    
    # Collect metrics keys
    metric_keys = set()
    for r in rows:
        metric_keys.update(r.metrics.keys())
    
    # Build anomaly lookup by timestamp
    anomaly_map = {}
    if anomalies:
        print(f"🔍 Building anomaly map for {device_id}: {len(anomalies)} anomalies")
        for anom in anomalies:
            # Build detection path badges
            path_badges = []
            if getattr(anom, 'path1_rules_triggered', False):
                path_badges.append('📊 Rules')
            if getattr(anom, 'path2_fingerprint_triggered', False):
                path_badges.append('🔍 Fingerprint')
            if getattr(anom, 'path3_vector_triggered', False):
                path_badges.append('🎯 Vector Search')
            
            # Use detection_details if available, otherwise build from metrics
            if hasattr(anom, 'detection_details') and anom.detection_details:
                # Format detection_details with proper line breaks for display
                reason_text = anom.detection_details.replace('; ', '\n').replace(' | ', '\n')
            else:
                # Fallback to old logic
                reasons = []
                if anom.metrics_snapshot:
                    similarity = anom.metrics_snapshot.get('similarity_score')
                    if similarity and similarity < 0.75:
                        reasons.append(f"Low similarity: {similarity:.3f}")
                    outliers = [k.replace('outlier_', '') for k in anom.metrics_snapshot.keys() if k.startswith('outlier_')]
                    if outliers:
                        reasons.append(f"Outliers: {', '.join(outliers[:3])}")
                reason_text = '\n'.join(reasons) if reasons else 'Anomalous behavior detected'

            # Build a clean source label for tooltips
            source_labels = []
            if getattr(anom, 'path1_rules_triggered', False):
                source_labels.append('Rules')
            if getattr(anom, 'path2_fingerprint_triggered', False):
                source_labels.append('Fingerprint')
            if getattr(anom, 'path3_vector_triggered', False):
                source_labels.append('Vector Search')
            source_text = ', '.join(source_labels) if source_labels else 'Unknown'

            # Round detected_at to nearest 10 seconds to match snapshot times
            detected_rounded = anom.detected_at.replace(second=(anom.detected_at.second // 10) * 10, microsecond=0)
            anomaly_map[detected_rounded] = {
                'score': anom.anomaly_score,
                'type': anom.anomaly_type,
                'source': source_text,
                'details': reason_text
            }
            print(f"  Added to map: {detected_rounded} -> score={anom.anomaly_score:.3f}, source={source_text}")
    
    # Create a small graph per metric
    graphs = []
    for metric in sorted(metric_keys):
        y = [r.metrics.get(metric) for r in rows]
        
        fig = go.Figure()
        
        # Main line trace
        fig.add_trace(go.Scatter(
            x=times, 
            y=y, 
            mode='lines', 
            name=metric,
            line=dict(color='#3498db', width=2)
        ))
        
        # Add anomaly markers
        anomaly_times = [t for t, flag in zip(times, anomaly_flags) if flag]
        anomaly_y = [y[i] for i, flag in enumerate(anomaly_flags) if flag]
        
        if anomaly_times:
            # Build hover text for anomaly points
            hover_texts = []
            print(f"  Building hover texts for {metric}: {len(anomaly_times)} anomaly times, map has {len(anomaly_map)} entries")
            for t in anomaly_times:
                # Round to nearest 10 seconds to match anomaly_map keys
                t_rounded = t.replace(second=(t.second // 10) * 10, microsecond=0)
                if t_rounded in anomaly_map:
                    anom_info = anomaly_map[t_rounded]
                    source = anom_info.get('source', 'Unknown')
                    details = anom_info.get('details')
                    hover_texts.append(f"⚠️ {t.strftime('%H:%M:%S')} | {source}")
                else:
                    hover_texts.append(f"⚠️ {t.strftime('%H:%M:%S')}")
            
            fig.add_trace(go.Scatter(
                x=anomaly_times,
                y=anomaly_y,
                mode='markers',
                name='Anomaly',
                marker=dict(
                    size=12,
                    color='#e74c3c',
                    symbol='x',
                    line=dict(width=2, color='#c0392b')
                ),
                text=hover_texts,
                hoverinfo='text'
            ))
        
        fig.update_layout(
            title=metric.replace('_', ' ').title(),
            margin=dict(l=20, r=10, t=30, b=20),
            height=220,
            template='plotly_white',
            xaxis=dict(showgrid=False),
            yaxis=dict(showgrid=True),
            showlegend=False
        )
        graphs.append(dcc.Graph(figure=fig, config={'displayModeBar': False}))
    
    # Render as CSS grid
    return html.Div(graphs, style={
        'display': 'grid',
        'gridTemplateColumns': 'repeat(auto-fill, minmax(320px, 1fr))',
        'gap': '16px'
    })


# Handle device card clicks → update URL
@app.callback(
    Output('url', 'search'),
    Input({'type': 'device-card', 'device_id': ALL}, 'n_clicks'),
    State('url', 'search'),
    prevent_initial_call=True
)
def on_device_click(n_clicks_list, current_search):
    # Check if this was actually triggered by a real click
    if not ctx.triggered_id:
        return no_update
    
    # Get which card was clicked
    triggered_id = ctx.triggered_id
    if not isinstance(triggered_id, dict) or 'device_id' not in triggered_id:
        return no_update
    
    # Find the index of the triggered card to check its n_clicks
    triggered_prop = ctx.triggered[0]['prop_id']
    # triggered_prop looks like: '{"device_id":"RTU-002","type":"device-card"}.n_clicks'
    
    # Only update if we have a real click (not 0 or None)
    # The issue is cards recreating with n_clicks=0 triggers this callback
    if not any(n_clicks_list):  # All are None or 0
        return no_update
    
    device_id = triggered_id['device_id']
    new_url = f'?device={device_id}'
    
    # Don't update if URL would be the same
    if current_search == new_url:
        return no_update
    
    print(f"Device clicked: {device_id}, updating URL to {new_url}")
    return new_url


# Update label and graphs when selection or time range changes
@app.callback(
    [Output('selected-device-label', 'children'), Output('device-metric-graphs', 'children')],
    [Input('url', 'search'), Input('hours-back', 'value')],
    [State('interval-component', 'n_intervals')]
)
def update_device_detail(url_search, hours_back, _n):
    # Parse device from URL
    selected_device_id = None
    if url_search and 'device=' in url_search:
        # Extract device_id from ?device=RTU-001
        try:
            selected_device_id = url_search.split('device=')[1].split('&')[0]
        except:
            pass
    
    # If no device in URL, pick the first available
    if not selected_device_id:
        devices = get_latest_device_states()
        if not devices:
            return no_update, no_update
        selected_device_id = devices[0]['device_id']
        print(f"No device in URL, defaulting to: {selected_device_id}")
    else:
        print(f"URL has device: {selected_device_id}")
    
    rows = get_device_history(selected_device_id, hours_back or 6)
    anomalies = get_anomaly_events(selected_device_id, hours_back or 6)
    graphs = build_metric_graphs(selected_device_id, rows, anomalies)
    return selected_device_id, graphs


# Separate callback to refresh graphs on interval without changing selection
@app.callback(
    Output('device-metric-graphs', 'children', allow_duplicate=True),
    [Input('interval-component', 'n_intervals')],
    [State('url', 'search'), State('hours-back', 'value')],
    prevent_initial_call=True
)
def refresh_device_graphs(_n, url_search, hours_back):
    # Parse device from URL
    selected_device_id = None
    if url_search and 'device=' in url_search:
        try:
            selected_device_id = url_search.split('device=')[1].split('&')[0]
        except:
            pass
    
    if not selected_device_id:
        return no_update
    rows = get_device_history(selected_device_id, hours_back or 6)
    anomalies = get_anomaly_events(selected_device_id, hours_back or 6)
    return build_metric_graphs(selected_device_id, rows, anomalies)


@app.callback(
    Output('detection-path-cards', 'children'),
    Input('interval-component', 'n_intervals'),
    State('anomaly-device', 'value'),
)
def update_detection_paths(_n, device_id):
    """Refresh the three detection-path cards every interval tick."""
    if not device_id:
        return build_detection_path_cards(None)
    latest = get_latest_anomaly_event(device_id)
    return build_detection_path_cards(latest)


@app.callback(
    Output('ollama-status-bar', 'children'),
    Input('interval-component', 'n_intervals'),
)
def update_ollama_status(_n):
    """Refresh Ollama status every interval tick."""
    status = get_ollama_status()

    if not status['healthy']:
        return html.Div([
            html.Span('🦙 Ollama', style={
                'fontWeight': 'bold', 'fontSize': '14px', 'color': '#6a1b9a',
                'marginRight': '12px',
            }),
            html.Span('OFFLINE', style={
                'padding': '2px 8px', 'borderRadius': '8px',
                'backgroundColor': '#95a5a6', 'color': 'white',
                'fontSize': '11px', 'fontWeight': 'bold', 'marginRight': '12px',
            }),
            html.Span(f'{OLLAMA_BASE_URL}', style={
                'fontSize': '12px', 'color': '#7f8c8d',
            }),
        ], style={'display': 'flex', 'alignItems': 'center'})

    # Build running model chips
    model_chips = []
    for m in status['running_models']:
        size_label = f"{m['size_gb']:.1f}GB" if m['size_gb'] > 0 else ''
        vram_label = f"VRAM {m['vram_gb']:.1f}GB" if m['vram_gb'] > 0 else ''
        detail = ' / '.join(filter(None, [size_label, vram_label]))
        model_chips.append(html.Span([
            html.Span(m['name'], style={'fontWeight': 'bold'}),
            html.Span(f"  ({detail})" if detail else '', style={'color': '#7f8c8d'}),
        ], style={
            'padding': '3px 10px',
            'borderRadius': '10px',
            'backgroundColor': '#e1bee7',
            'fontSize': '12px',
            'color': '#4a148c',
            'marginRight': '8px',
        }))

    embed_badge_color = '#27ae60' if status['embedding_model_loaded'] else '#f39c12'
    embed_badge_text = 'LOADED' if status['embedding_model_loaded'] else 'NOT LOADED'

    return html.Div([
        # Left: icon + version + health
        html.Div([
            html.Span('🦙 Ollama', style={
                'fontWeight': 'bold', 'fontSize': '14px', 'color': '#6a1b9a',
                'marginRight': '10px',
            }),
            html.Span('ONLINE', style={
                'padding': '2px 8px', 'borderRadius': '8px',
                'backgroundColor': '#27ae60', 'color': 'white',
                'fontSize': '11px', 'fontWeight': 'bold', 'marginRight': '10px',
            }),
            html.Span(f'v{status["version"]}', style={
                'fontSize': '12px', 'color': '#7f8c8d', 'marginRight': '16px',
            }),
        ], style={'display': 'flex', 'alignItems': 'center'}),

        # Center: running models
        html.Div([
            html.Span('Running: ', style={
                'fontSize': '12px', 'color': '#7f8c8d', 'marginRight': '6px',
            }),
            *model_chips,
        ] if model_chips else [
            html.Span('No models loaded', style={
                'fontSize': '12px', 'color': '#95a5a6', 'fontStyle': 'italic',
            }),
        ], style={'display': 'flex', 'alignItems': 'center'}),

        # Right: embedding model status
        html.Div([
            html.Span(f'Embeddings ({EMBEDDINGS_MODEL}): ', style={
                'fontSize': '12px', 'color': '#7f8c8d', 'marginRight': '6px',
            }),
            html.Span(embed_badge_text, style={
                'padding': '2px 8px', 'borderRadius': '8px',
                'backgroundColor': embed_badge_color, 'color': 'white',
                'fontSize': '11px', 'fontWeight': 'bold',
            }),
        ], style={'display': 'flex', 'alignItems': 'center'}),
    ], style={
        'display': 'flex',
        'justifyContent': 'space-between',
        'alignItems': 'center',
        'flexWrap': 'wrap',
        'gap': '8px',
    })


@app.callback(
    Output('tunnel-status-bar', 'children'),
    Input('interval-component', 'n_intervals'),
)
def update_tunnel_status(_n):
    """Refresh Cloudflare tunnel status every interval tick."""
    tunnels = [
        ('Dashboard', 'dashboard'),
    ]

    chips = []
    for label, name in tunnels:
        ts = get_tunnel_status(name)
        if ts['running'] and ts['url']:
            chips.append(html.Span([
                html.Span(f'{label}: ', style={
                    'fontSize': '12px', 'color': '#7f8c8d', 'marginRight': '4px',
                }),
                html.A(ts['url'], href=ts['url'], target='_blank', style={
                    'fontSize': '12px', 'color': '#6a1b9a', 'fontWeight': 'bold',
                    'textDecoration': 'none',
                }),
            ], style={'marginRight': '24px'}))
        elif ts['running']:
            chips.append(html.Span([
                html.Span(f'{label}: ', style={'fontSize': '12px', 'color': '#7f8c8d'}),
                html.Span('tunnel active (URL pending)', style={
                    'fontSize': '12px', 'color': '#f39c12', 'fontStyle': 'italic',
                }),
            ], style={'marginRight': '24px'}))

    if not chips:
        return html.Div([
            html.Span('☁️ Tunnels: ', style={
                'fontSize': '12px', 'color': '#7f8c8d', 'marginRight': '4px',
            }),
            html.Span('none active', style={
                'fontSize': '12px', 'color': '#95a5a6', 'fontStyle': 'italic',
            }),
            html.Span(' — run ', style={'fontSize': '12px', 'color': '#95a5a6'}),
            html.Code('dashboard-tunnel start', style={
                'fontSize': '11px', 'backgroundColor': '#e8e0ed', 'padding': '1px 6px',
                'borderRadius': '3px',
            }),
        ], style={'display': 'flex', 'alignItems': 'center'})

    return html.Div([
        html.Span('☁️ Tunnels: ', style={
            'fontSize': '12px', 'color': '#7f8c8d', 'marginRight': '8px',
        }),
        *chips,
    ], style={'display': 'flex', 'alignItems': 'center', 'flexWrap': 'wrap'})


# ---- Anomaly control callbacks -------------------------------------------

@app.callback(
    Output('anomaly-status', 'children', allow_duplicate=True),
    [Input('btn-inject', 'n_clicks'), Input('btn-clear', 'n_clicks')],
    [State('anomaly-device', 'value'), State('anomaly-type', 'value')],
    prevent_initial_call=True,
)
def handle_anomaly_buttons(inject_clicks, clear_clicks, device_id, anomaly_type):
    """Inject or clear an anomaly via the producer control API."""
    triggered = ctx.triggered_id
    if not triggered:
        return no_update

    if triggered == 'btn-inject':
        endpoint = f'{PRODUCER_API}/anomaly/start'
    else:
        endpoint = f'{PRODUCER_API}/anomaly/stop'

    try:
        resp = requests.post(
            endpoint,
            json={'device_id': device_id, 'anomaly_type': anomaly_type},
            timeout=3,
        )
        data = resp.json()
        if resp.ok:
            active = data.get('active_anomalies', [])
            if active:
                return html.Span(
                    f"Active: {', '.join(active)}",
                    style={'color': '#e74c3c', 'fontWeight': 'bold'},
                )
            return html.Span("No active anomalies", style={'color': '#27ae60'})
        return html.Span(f"Error: {data.get('error', 'unknown')}", style={'color': '#e74c3c'})
    except requests.exceptions.ConnectionError:
        return html.Span("Cannot reach producer API", style={'color': '#95a5a6'})
    except Exception as e:
        return html.Span(f"Error: {e}", style={'color': '#e74c3c'})


@app.callback(
    Output('anomaly-status', 'children'),
    Input('interval-component', 'n_intervals'),
)
def refresh_anomaly_status(_n):
    """Auto-refresh anomaly status from producer control API."""
    try:
        resp = requests.get(f'{PRODUCER_API}/anomaly/status', timeout=2)
        if not resp.ok:
            return html.Span("API error", style={'color': '#95a5a6'})
        data = resp.json()
        parts = []
        for dev_id, info in data.items():
            active = info.get('active_anomalies', [])
            if active:
                parts.append(f"{dev_id}: {', '.join(active)}")
        if parts:
            return html.Span(
                f"Active: {' | '.join(parts)}",
                style={'color': '#e74c3c', 'fontWeight': 'bold'},
            )
        return html.Span("No active anomalies", style={'color': '#27ae60'})
    except requests.exceptions.ConnectionError:
        return html.Span("Producer API offline", style={'color': '#95a5a6'})
    except Exception:
        return html.Span("Status unavailable", style={'color': '#95a5a6'})


if __name__ == '__main__':
    print("=" * 60)
    print("🚀 Starting IoT Device Monitor Dashboard")
    print("=" * 60)
    print(f"\nConnected to ScyllaDB: {scylla_hosts[0]}")
    print(f"Keyspace: {scylla_keyspace}")
    print(f"\n📊 Dashboard URL: http://127.0.0.1:8050")
    print("\nPress Ctrl+C to stop\n")
    
    app.run_server(debug=True, host='0.0.0.0', port=8050)
