# ClimateScope development

- Keep application sources in this workspace. Run Hadoop, Python 3.12, PySpark and Streamlit in Ubuntu WSL2. Keep Hadoop, HDFS storage and the virtual environment on the native Linux filesystem.
- Use genuine HDFS with replication 1 and Spark local[2] with a 2 GB driver. Never fall back to local data in Spark. Never format an existing NameNode. Require explicit approval before initializing a new NameNode. Never request a sudo password.
- Use actual historical Open-Meteo ERA5 data. Synthetic inputs belong only in labelled test fixtures. Preserve source provenance, rejects and prior successful dashboard runs.
- Use Spark for primary cleaning and analytics. Use Pandas for independent validation and exact recombination of precomputed dashboard aggregates.
- Update TASKS.md with actual evidence. Never report skipped or unexecuted checks as passed. Avoid Docker, cloud infrastructure and academic submission documents.