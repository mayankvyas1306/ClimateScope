# AI assistance log

| Tool and role | Actual prompt | Decision and verification |
| --- | --- | --- |
| ChatGPT-assisted planning prompt supplied by the user | The complete master prompt is preserved in [PROJECT_REQUIREMENTS.md](../PROJECT_REQUIREMENTS.md). | Preserved the requested Open-Meteo → HDFS → PySpark → Parquet → dashboard architecture and independent verification. |
| Codex development in this chat | “Build the complete ClimateScope application inside the currently selected workspace.” The attachment also required “Actually execute the complete application” and verification of weighted means, rainfall, humidity, seasons, rainy days, duplicates and combined filters. | Implemented Python acquisition and HDFS commands, Spark data validation and monthly sufficient statistics, then native Streamlit and Plotly pages. Verified real input and used an independent daily-record Pandas calculation and known-answer Spark fixtures. |
| Codex debugging in this chat | The same attached prompt requested “Fix discovered issues and rerun tests.” | Fixed Hadoop daemon startup by checking the status text and releasing the setup lock in daemon children. Enabled Streamlit headless mode after its first-run email prompt blocked automation. Corrected duplicate invalid-temperature reason reporting surfaced by a fixture and restored filter defaults on page changes after browser inspection. |

Development occurred in Codex. No Antigravity development interactions were supplied or conducted in this chat.