"""Tsunami monitoring dashboard: one Plotly Dash app at http://localhost:8050 (final project).

Two tabs share one header, one Refresh button and one copy of the latest Gold pair:
- "What is happening in the Pacific?" (storytelling view, for the monitoring analyst)
- "Data governance" (data quality and pipeline health, for the data team)

Both views read only the Gold layer. Run with: python -m dashboard.app
"""

import os

from dash import Dash, dcc

from dashboard import governance_app, shell, storytelling_app, theme

TITLE = "Monitoring Dashboard"
SUBTITLE = "Recent Pacific earthquakes, official tsunami bulletins, the historical record and data health"


def layout():
    pair = shell.cache.get()
    return shell.page(TITLE, SUBTITLE, dcc.Tabs(id="view", value="story", className="mb-3", children=[
        dcc.Tab(label=storytelling_app.TITLE, value="story", children=storytelling_app.content(pair)),
        dcc.Tab(label="Data governance", value="governance", children=governance_app.content(pair)),
    ]))


app = shell.with_css(Dash(__name__, external_stylesheets=[theme.STYLESHEET], title="Tsunami Monitoring"),
                     storytelling_app.CSS, governance_app.CSS)
app.layout = layout

if __name__ == "__main__":
    # 127.0.0.1 locally; the Docker image sets DASH_HOST=0.0.0.0 so the published port is reachable
    app.run(host=os.environ.get("DASH_HOST", "127.0.0.1"), port=8050, load_dotenv=False)
