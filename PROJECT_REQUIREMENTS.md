# MASTER PROJECT DEVELOPMENT PROMPT

## 1. Role and project objective

Act as a senior Python developer, Big Data Analytics engineer, Hadoop and Spark engineer, UI/UX designer and software testing engineer.

Build a complete, fully functional, end-to-end Big Data Analytics application named:

**ClimateScope – Weather and Climate Data Analytics using Hadoop and PySpark**

This project is for the Big Data Analytics Experiential Learning Activity at The National Institute of Engineering, Mysuru.

Selected topic: **Topic 8 – Weather and Climate Data Analytics.**

The prescribed requirements are:

- Dataset containing temperature, rainfall and humidity records.
- AI-assisted development using ChatGPT and PySpark.
- Analysis of seasonal trends and weather variations.
- Climate analytics dashboard with interactive trend graphs.
- Actual Hadoop HDFS integration.
- PySpark data cleaning, transformation and analysis.
- Independent verification of AI-generated code and analytical results.

Your primary objective is to build a technically correct, complete, reliable, visually professional and easy-to-execute application.

Keep the implementation as simple as possible without compromising functionality, accuracy or the mandatory technical requirements.

Do not merely generate an implementation plan, prototype, static dashboard, sample code or partially implemented application.

You must create the actual project files, install or configure necessary dependencies where permitted, execute the application, test its functionality, identify errors and fix them.

Prioritize correctness over unnecessary features.

Do not spend development time creating academic reports, reflection documents, video scripts, presentations, viva questions or group contribution documents. These will be prepared separately after the application is completed.

---

## 2. Mandatory technical requirements

The application must satisfy the following prescribed assessment components.

### A. Hadoop HDFS – 5 marks

- Store the actual weather dataset in Hadoop Distributed File System.
- Demonstrate basic Hadoop operations.
- Create HDFS directories.
- Upload the dataset.
- List files and directories.
- Read and preview the dataset.
- Inspect file sizes.
- Download files.
- Verify uploaded and downloaded data.
- Display actual Hadoop cluster status.
- Ensure PySpark reads the actual dataset directly from HDFS.

### B. Apache Spark/PySpark – 8 marks

- Use actual Apache Spark through PySpark.
- Clean the dataset.
- Transform the dataset.
- Perform at least three meaningful analytical operations.
- Implement all six analytical operations specified in this prompt.
- Store processed data and analytical results.
- Ensure all analytical calculations are mathematically correct.

### C. AI-assisted programming – 5 marks

- Use AI assistance for Spark code generation, debugging and optimization.
- Maintain a concise log of actual AI prompts and implementation decisions.
- Record how AI-generated suggestions were verified.
- Independently validate AI-generated code and analytical outputs.
- Distinguish ChatGPT planning assistance from Antigravity development assistance.
- Do not fabricate AI interactions, debugging history or verification results.

### D. Interactive visualization – 7 marks

- Create an interactive dashboard using Python Plotly.
- Include at least three appropriate visualizations.
- Implement all six analytical sections specified below.
- Identify meaningful patterns and trends.
- Implement functional city, year and season filters.
- Ensure every chart, table, KPI and insight is based on actual analytical results.
- Provide CSV downloads of filtered results.

The remaining academic reflection requirement will be handled separately by the students.

Do not omit any technical requirement.

---

## 3. Technology stack and development constraints

Use the existing Python 3.12.3 installation.
Select compatible dependency versions and use a virtual environment.

- Java 17.
- Apache Hadoop 3.4.x.
- Apache Spark/PySpark 3.5.x.
- Streamlit.
- Plotly.
- Pandas.
- Requests.
- Pytest.
- CSV.
- Parquet.

Verify actual compatibility between the selected dependency versions before installation.

Pin the final tested Python dependency versions in requirements.txt.

Use Pandas only for:

- Loading visualization-ready results.
- Preparing chart data.
- Selecting and combining precomputed analytical results correctly.
- Independently verifying Spark calculations.

PySpark must perform the primary data cleaning, transformation and analytical processing.

### Development environment

The development machine is Windows.

Use Ubuntu WSL2 or an existing Linux environment for Hadoop, PySpark and the Streamlit application.

Inspect the existing system before installing anything.

Check:

- Operating system.
- WSL availability.
- Python version.
- Java version.
- JAVA_HOME.
- Existing Hadoop installation.
- HADOOP_HOME.
- Hadoop configuration.
- Existing Spark or PySpark installation.
- Available disk space.
- Available memory.
- Required ports.

Reuse existing compatible installations wherever possible.

Use a single-node pseudo-distributed Hadoop setup and Spark local execution mode to minimize complexity.

Do not create a multi-node cluster unnecessarily.

If WSL2 installation or another system-level operation requires administrator permission or a reboot, explain the exact required action and continue with independent development tasks wherever possible.

### Do not introduce

- Docker.
- Kubernetes.
- React.
- Node.js.
- Flask.
- FastAPI.
- MongoDB.
- MySQL.
- PostgreSQL.
- Authentication systems.
- User registration.
- Paid APIs.
- Cloud deployment.
- Machine learning models.
- Weather forecasting.
- Large Language Model API integration.
- Unnecessary microservices.
- Complex software architecture.

This is a Big Data Analytics academic application, not a commercial weather forecasting platform.

Use straightforward, modular and readable Python code that undergraduate students can understand.

---

## 4. Application architecture

Implement the following architecture:

    Open-Meteo Historical Weather API
                    |
                    v
         Raw Weather CSV Dataset
                    |
                    v
             Hadoop HDFS
                    |
                    v
           PySpark Data Loading
                    |
                    v
         Data Quality Inspection
                    |
                    v
          Cleaning & Transformation
                    |
                    v
          Six Analytical Operations
                    |
                    v
        HDFS Parquet Result Storage
                    |
                    v
       Local Visualization-Ready Results
                    |
                    v
        Streamlit + Plotly Dashboard

Implement independent validation alongside the PySpark processing pipeline.

HDFS must be a genuinely functioning part of the architecture.

Do not create an application that processes a local CSV using Pandas while merely displaying Hadoop and Spark names in the interface.

---

## 5. Dataset acquisition

Use actual historical weather estimates from the Open-Meteo Historical Weather API.

Documentation:

https://open-meteo.com/en/docs/historical-weather-api

API endpoint:

https://archive-api.open-meteo.com/v1/archive

Collect daily historical weather data from January 1, 2020, through December 31, 2025, for the following cities:

| City | Latitude | Longitude |
|---|---:|---:|
| Bengaluru | 12.9716 | 77.5946 |
| Mysuru | 12.2958 | 76.6394 |
| Mumbai | 19.0760 | 72.8777 |
| Delhi | 28.6139 | 77.2090 |
| Chennai | 13.0827 | 80.2707 |

Use Asia/Kolkata as the timezone.

Use a consistent historical reanalysis model across all cities and dates wherever supported.

### Required weather variables

- temperature_2m_mean
- temperature_2m_max
- temperature_2m_min
- rain_sum
- relative_humidity_2m_mean

Verify API support for these variables and the selected historical model before implementing the downloader.

If daily mean humidity is unavailable, retrieve hourly relative humidity and calculate the daily average transparently.

If rain_sum is unavailable, do not silently substitute precipitation_sum. Document any substitution and update the dataset schema, labels and analytical definitions accordingly.

### Required dataset schema

Create a consolidated CSV file named:

data/raw/weather_data.csv

| Column | Data type | Description |
|---|---|---|
| date | Date | Observation date |
| city | String | City name |
| latitude | Double | City latitude |
| longitude | Double | City longitude |
| temperature_mean | Double | Daily mean temperature |
| temperature_max | Double | Daily maximum temperature |
| temperature_min | Double | Daily minimum temperature |
| rainfall | Double | Daily rainfall |
| humidity | Double | Daily mean relative humidity |

Units:

- Temperature: Degrees Celsius.
- Rainfall: Millimetres.
- Humidity: Percentage.

Expected record count with complete coverage: 10,960 daily city records.

Calculate the actual number of downloaded records rather than assuming the expected count is correct.

### Dataset downloader requirements

Create a reusable Python downloader that:

- Downloads actual historical data.
- Handles HTTP errors.
- Handles network failures.
- Uses reasonable request timeouts.
- Implements bounded retries.
- Respects API rate limits.
- Validates response structure.
- Validates variable lengths.
- Validates dates.
- Preserves missing values.
- Consolidates all five cities.
- Prevents accidental duplicate downloads.
- Caches successful responses.
- Avoids unnecessary API requests.
- Preserves the raw dataset.
- Records data provenance and attribution.
- Stores the actual downloaded date range.
- Stores the selected weather model.
- Records the actual number of records.

Store dataset metadata in a JSON file.

Do not generate random weather records or synthetic production datasets.

Synthetic records are permitted only as clearly labelled test fixtures.

If the API is unavailable, implement a documented compatible CSV import mechanism.

Never silently replace missing real data with synthetic data.

Clearly identify the dataset as historical reanalysis estimates rather than necessarily direct weather station observations.

---

## 6. Actual Hadoop HDFS integration

Implement real Hadoop Distributed File System integration.

Use a configurable HDFS base directory.

Default:

    /climatescope

Use the following HDFS directory structure:

    /climatescope/
        raw/
            weather_data.csv

        processed/
            clean_weather/
            rejected_records/

        analytics/
            monthly_temperature/
            seasonal_weather/
            rainfall_analysis/
            humidity_analysis/
            city_comparison/
            yearly_trends/

Use the NameNode address from the actual Hadoop configuration.

For a new local installation, a possible default is:

    hdfs://localhost:9000

Do not assume this port is correct without verifying the actual configuration.

Check the configured default filesystem using:

    hdfs getconf -confKey fs.defaultFS

### Hadoop operations

Implement and demonstrate the following operations:

    hdfs dfs -mkdir -p /climatescope/raw

    hdfs dfs -put -f data/raw/weather_data.csv /climatescope/raw/

    hdfs dfs -ls /climatescope/raw

    hdfs dfs -du -h /climatescope/raw

    hdfs dfs -count /climatescope/raw

    hdfs dfsadmin -report

Also implement:

- Bounded dataset preview using HDFS commands.
- File download using hdfs dfs -get.
- File copying using hdfs dfs -cp.
- Temporary demonstration directory creation.
- Removal of only temporary demonstration files.
- Recursive listing of project directories where useful.

Never delete unrelated HDFS directories.

Use SHA-256 or an equivalent byte-level checksum to verify that uploaded and downloaded datasets contain identical data.

### Hadoop configuration

For a new single-node installation, use an appropriate replication factor of one.

Verify:

- NameNode availability.
- DataNode availability.
- HDFS connectivity.
- Active DataNode count.
- HDFS safe mode status.
- Dataset upload success.
- Dataset accessibility from Spark.

Never format an existing NameNode.

If initializing a new NameNode is necessary, explain the operation and obtain approval before formatting.

Do not overwrite existing Hadoop configuration files without approval.

Hadoop connectivity checks must distinguish actual HDFS access from local filesystem access.

Do not display successful HDFS integration merely because a Hadoop executable exists.

### Spark connectivity

PySpark must read the raw dataset using a genuine HDFS URI.

For example:

    hdfs://localhost:9000/climatescope/raw/weather_data.csv

Use the actual configured NameNode address.

Ensure the Spark runtime is compatible with the Hadoop filesystem client.

Do not silently fall back to reading a local file if HDFS access fails.

---

## 7. PySpark processing pipeline

Create a complete Spark processing pipeline.

Use a properly configured SparkSession.

Use configurable Spark local execution mode appropriate to the available hardware.

Avoid unnecessarily high memory allocation.

Ensure Spark sessions are managed correctly and stopped when no longer required.

### Step 1: Load raw dataset

Read weather_data.csv directly from HDFS.

Use an explicit schema.

Handle malformed CSV records and invalid numeric values transparently.

Preserve sufficient information to explain rejected records.

Verify the expected columns before processing.

### Step 2: Data quality inspection

Calculate:

- Original number of records.
- Number of columns.
- Missing values per column.
- Invalid records.
- Exact duplicate records.
- Conflicting duplicate city-date records.
- Actual date range.
- Available cities.
- Number of records per city.
- Missing city-date combinations.
- Data coverage percentage.

Generate an actual machine-readable data quality summary.

### Step 3: Data cleaning

Implement:

- Exact duplicate removal.
- Detection of conflicting records sharing the same city and date.
- Conversion of dates to Spark DateType.
- Numeric data type conversion.
- Validation of mandatory fields.
- Missing value handling.
- Invalid date handling.
- Rejection of invalid or non-finite numeric values.
- Humidity validation between 0 and 100.
- Non-negative rainfall validation.
- Temperature consistency validation.

Temperature consistency condition:

    temperature_min <= temperature_mean <= temperature_max

Validate city names and date ranges against the configured dataset scope.

Use a consistent and documented policy for conflicting duplicates.

Prefer quarantining ambiguous conflicting records rather than arbitrarily selecting one.

Do not replace missing rainfall with zero.

Do not generate random replacement values.

Do not silently discard records.

Preserve rejected records with appropriate rejection reasons.

Ensure record counts reconcile correctly:

    Raw record count =
    Cleaned record count +
    Removed exact duplicates +
    Rejected record count

Avoid counting the same rejected record multiple times when calculating the total number of removed records.

### Step 4: Data transformation

Add the following columns using PySpark built-in functions:

- year
- month
- month_name
- day
- year_month
- season
- season_order
- temperature_range
- is_rainy_day

Use the following simplified Indian meteorological season classification:

| Season | Months |
|---|---|
| Winter | January, February |
| Summer / Pre-monsoon | March, April, May |
| Monsoon | June, July, August, September |
| Post-monsoon | October, November, December |

Use this classification consistently throughout the application.

Clearly indicate that it is a standardized analytical grouping and does not represent the exact local monsoon onset and withdrawal dates of every city.

Calculate:

    temperature_range = temperature_max - temperature_min

Define a rainy day as:

    rainfall >= 2.5 mm

Use a consistent rainy-day threshold throughout the pipeline, dashboard, validation script and generated insights.

### Step 5: Save cleaned dataset

Save the cleaned dataset in HDFS using Parquet.

Location:

    /climatescope/processed/clean_weather/

Save rejected records separately.

Use the cleaned Spark DataFrame as the source of all analytical calculations.

Use Spark DataFrame operations and built-in functions instead of unnecessary Python loops or user-defined functions.

Use caching only where beneficial and release cached data when appropriate.

---

## 8. Six mandatory analytical operations

Implement all six analytical operations using PySpark.

### Analysis 1: Monthly temperature trends

Group records by city, year and month.

Calculate:

- Average daily mean temperature.
- Highest recorded daily maximum temperature.
- Lowest recorded daily minimum temperature.
- Average daily temperature range.
- Number of valid daily records.

Visualization:

- Interactive line chart.
- Mean temperature trend.
- Maximum and minimum temperature trends.

Ensure maximum and minimum values are calculated correctly rather than averaging extrema.

Sort months chronologically.

### Analysis 2: Seasonal weather trends

Group records by city, year and season.

Calculate:

- Average temperature.
- Total seasonal rainfall.
- Average humidity.
- Number of rainy days.
- Number of valid records.

Visualization:

- Grouped bar charts.
- Seasonal temperature comparison.
- Seasonal rainfall comparison.
- Seasonal humidity comparison.

Use the correct season ordering.

Allow the user to select the weather metric being compared.

### Analysis 3: Rainfall patterns

Group records by city, year and month.

Calculate:

- Total monthly rainfall.
- Average daily rainfall.
- Maximum daily rainfall.
- Number of rainy days.
- Rainy-day percentage.

Formula:

    Rainy-day percentage =
    Number of rainy days / Number of valid days × 100

Identify the month with the highest total rainfall for the selected data.

Visualization:

- Interactive monthly rainfall bar chart.
- Rainy-day trend chart.

Clearly distinguish total rainfall from average rainfall.

### Analysis 4: Humidity analysis

Group records by city, year and month.

Calculate:

- Average daily mean humidity.
- Minimum daily mean humidity.
- Maximum daily mean humidity.
- Number of valid records.

Identify the most humid month and season.

Visualization:

- Interactive humidity line chart.
- Optional monthly humidity heatmap.

Do not label the minimum daily mean humidity as the actual minimum hourly humidity.

### Analysis 5: City-wise weather comparison

Compare the selected cities using:

- Average temperature.
- Average daily maximum temperature.
- Average humidity.
- Total rainfall.
- Number of rainy days.
- Rainy-day percentage.

Visualization:

- Interactive city comparison bar chart.
- Metric selection control.

Use equivalent selected date ranges.

Where coverage differs, display the valid record count or data coverage and disclose the comparison limitation.

### Analysis 6: Yearly weather trends

Group records by city and year.

Calculate:

- Average annual temperature.
- Total annual rainfall.
- Average annual humidity.
- Annual rainy-day count.
- Number of valid records.

Calculate year-over-year changes when consecutive years are available.

Visualization:

- Interactive yearly line charts.
- Year-wise temperature trends.
- Year-wise rainfall trends.
- Year-wise humidity trends.

Do not calculate year-over-year changes between non-consecutive years.

If a season filter is applied, clearly label yearly results as selected-season results rather than complete annual results.

Do not claim that six years of historical data establishes long-term climate change.

Describe the results as historical weather variations and short-period trends.

---

## 9. Mathematical accuracy and aggregation rules

This section is mandatory.

All analytical calculations must be mathematically correct under every supported filter combination.

Do not calculate an unweighted average of monthly averages when months contain different numbers of valid records.

Use weighted averages wherever required.

For example:

    Overall average temperature =
    Sum of temperature values / Total valid temperature records

When combining precomputed aggregates:

    Weighted average =
    Sum of (group average × group record count)
    / Sum of group record counts

Prefer storing the original sums and counts to avoid rounding errors.

For rainfall:

- Use sums for total rainfall.
- Use rainfall sum divided by valid record count for average daily rainfall.
- Use maximum values for maximum daily rainfall.

For humidity:

- Calculate weighted means correctly.
- Keep humidity values within the valid range.

For rainy days:

- Sum rainy-day indicators.
- Use valid day counts as the denominator for percentages.

When multiple cities are selected, clearly distinguish:

- Individual city rainfall totals.
- Combined rainfall across all selected cities.
- Average rainfall per city.

Do not misleadingly present combined multi-city rainfall as rainfall at a single geographical location.

When multiple cities are selected, label rainy-day counts as rainy city-days where appropriate.

Use consistent units everywhere.

Round values only for display.

Preserve sufficient numeric precision in stored analytical results.

All filters must support correct recombination of analytical outputs.

For simplicity and performance, use Spark-generated city-year-month aggregates containing sufficient statistics, including:

- Record counts.
- Temperature sums.
- Maximum-temperature sums.
- Humidity sums.
- Rainfall sums.
- Rainy-day counts.
- Required minimum values.
- Required maximum values.
- Temperature-range sums.

Use these aggregates to produce filtered seasonal, city-wise and yearly results correctly.

If a calculation cannot be performed accurately using the existing aggregates, perform the necessary computation with Spark.

---

## 10. Analytical result storage

Save all six analytical results to their respective HDFS directories using Parquet.

Also export visualization-ready results locally.

Use:

    data/output/

Required local files:

    monthly_temperature.csv
    seasonal_weather.csv
    rainfall_analysis.csv
    humidity_analysis.csv
    city_comparison.csv
    yearly_trends.csv
    monthly_aggregates.csv
    clean_weather.parquet
    data_quality.json
    pipeline_metadata.json

Adjust file formats only where there is a clear technical reason.

Ensure the pipeline metadata includes:

- Source dataset identifier.
- Source dataset checksum.
- Processing timestamp.
- HDFS source path.
- Spark version.
- Raw record count.
- Cleaned record count.
- Processing duration.
- Processing status.
- Generated output files.

The dashboard must not mix results from different processing runs.

Prevent partially written analytical outputs from being treated as a successful pipeline run.

Use a temporary output location or another simple safe publication mechanism.

Publish new dashboard results only after processing succeeds.

If a new pipeline execution fails, retain the previous successful results and clearly label them as previously generated data.

The dashboard must not execute the entire Spark pipeline every time the user changes a filter or opens a page.

Use caching appropriately.

Invalidate cached results when new successful pipeline outputs become available.

---

## 11. Streamlit dashboard

Build a complete four-page Streamlit application.

Application name:

**ClimateScope**

Subtitle:

**Weather and Climate Data Analytics using Hadoop HDFS and Apache PySpark**

### UI/UX requirements

Create a visually professional, modern, clean and responsive interface.

Use a consistent weather-inspired colour palette:

- Deep navy.
- Sky blue.
- Teal.
- White.
- Light grey.

Use:

- Clear navigation.
- Professional typography.
- Consistent spacing.
- Readable labels.
- Meaningful KPI cards.
- Appropriate chart types.
- Useful tooltips.
- Consistent chart colours for cities.
- Clear success and error messages.
- Appropriate loading indicators.
- Responsive column layouts.

Avoid:

- Excessive animations.
- Unnecessary gradients.
- Excessive custom CSS.
- Overcrowded charts.
- Decorative elements that reduce usability.
- Non-functional buttons.
- Placeholder visualizations.
- Hardcoded dashboard statistics.

Use native Streamlit components wherever possible to maintain simplicity and reliability.

Every interface element must have a clear purpose.

---

## 12. Page 1 – Overview dashboard

This is the main landing page.

Display:

- Application title.
- Brief application description.
- Dataset source.
- Number of cleaned weather records.
- Number of selected cities.
- Available years.
- Selected date range.
- Hadoop connection status.
- Last successful Spark processing status.
- Last successful processing timestamp.

### KPI cards

Display:

1. Average temperature.
2. Total rainfall.
3. Average humidity.
4. Rainy-day count.
5. Highest recorded daily maximum temperature.
6. Number of valid weather records.

All KPI values must be calculated from actual selected data.

Apply correct multi-city rainfall and rainy-day semantics.

### Interactive charts

Include:

- Monthly temperature trend.
- Monthly rainfall distribution.
- Seasonal weather comparison.
- City-wise weather comparison.

### Key insights

Automatically display meaningful observations derived from the selected results.

Examples:

- Warmest selected city.
- City with highest total rainfall.
- Most humid selected city.
- Month with highest rainfall.
- Season with highest average temperature.

Include numerical values and units.

Do not hardcode insights.

### Filters

Provide:

- City multiselect.
- Year multiselect.
- Season multiselect.
- Reset filters control.

Default to all available cities, years and seasons.

The dashboard must update correctly when selections change.

---

## 13. Page 2 – Weather Analytics

Provide all six analytical operations using tabs or clear sections:

1. Temperature Analysis.
2. Seasonal Analysis.
3. Rainfall Analysis.
4. Humidity Analysis.
5. City Comparison.
6. Yearly Trends.

Each section must contain:

- Appropriate interactive Plotly charts.
- Relevant numerical summaries.
- Analytical data table.
- Automatically generated insights.
- CSV download button.

Provide shared city, year and season filters.

Use consistent filter state across applicable pages.

### Chart functionality

All charts should support relevant Plotly features:

- Hover information.
- Zoom.
- Pan.
- Legend selection.
- Clear axes.
- Units.
- Readable chart titles.
- Chart image export where supported.

Use proper chronological sorting.

Ensure chart legends and colours consistently represent the same cities.

Ensure exported CSV files exactly correspond to the selected analytical results.

Handle empty selections safely.

If no records match the filters, display an informative message rather than crashing or showing misleading zero values.

---

## 14. Page 3 – HDFS Explorer

Build a functional Hadoop management and demonstration interface specifically for this project.

### Display actual information

- Hadoop connectivity.
- Configured NameNode address.
- NameNode availability.
- Active DataNode count where accessible.
- HDFS storage information.
- Raw dataset path.
- Cleaned dataset path.
- Analytical output directories.
- Actual HDFS file listing.
- File sizes.
- Number of files.
- Actual raw dataset preview.

### Functional controls

Provide buttons for:

- Check HDFS connectivity.
- Refresh HDFS information.
- Upload the local weather dataset.
- Preview the dataset stored in HDFS.
- Download the dataset from HDFS.
- Run the PySpark processing pipeline.
- View the latest pipeline execution result.

Every control must execute the actual corresponding operation.

Display actual command output, operation status and relevant error messages.

For the PySpark pipeline:

- Show a processing indicator.
- Prevent duplicate simultaneous executions.
- Report actual success or failure.
- Refresh dashboard results after successful completion.
- Preserve previous valid results if processing fails.

Use subprocess execution with validated argument lists where necessary.

Do not allow arbitrary command execution through the interface.

Do not provide unrestricted terminal access.

Do not allow destructive HDFS operations through the dashboard.

Restrict file operations to the configured project directories.

Use timeouts where appropriate.

If Hadoop is unavailable, display:

- An honest disconnected status.
- A useful error description.
- Instructions for starting or configuring Hadoop.

Never display a fake connected status.

---

## 15. Page 4 – Data Quality and Validation

Build a functional data quality and verification dashboard.

Display:

- Original dataset count.
- Cleaned dataset count.
- Exact duplicates removed.
- Rejected record count.
- Conflicting duplicate count.
- Missing values per column.
- Invalid values per column.
- Missing date coverage.
- Record counts per city.
- Data coverage percentages.
- Cleaning methodology.
- Rejection reasons.

### Visualizations

Include:

- Before-and-after record comparison.
- Missing value distribution.
- Rejected record reason distribution when rejected records exist.
- Data coverage comparison across cities.

### Dataset previews

Provide:

- Raw dataset preview.
- Cleaned dataset preview.
- Rejected record preview when applicable.

Keep previews bounded to avoid loading unnecessary data.

### Independent validation section

Display:

- Actual test name.
- Expected result.
- Actual Spark result.
- Difference.
- Pass/fail status.
- Validation execution timestamp.

Provide:

- Run independent validation button.
- Download validation results button.
- Download data quality summary button.

Do not display fabricated validation results.

If validation has not been executed, display Not Run.

If validation was performed against an older dataset or processing run, display a stale validation warning.

---

## 16. Automatic analytical insights

Implement a simple deterministic insights module.

Generate insights based on actual selected analytical data.

Include:

- City with highest average temperature.
- City with lowest average temperature.
- City with highest total rainfall.
- City with highest average humidity.
- Month with highest rainfall.
- Most humid month.
- Season with highest average temperature.
- Season with highest total rainfall.
- City with highest rainy-day percentage.
- Changes in average temperature between consecutive years.
- Changes in yearly rainfall where valid.

Every generated insight must include appropriate numerical values, units and time periods.

For example:

    Mumbai recorded the highest total rainfall among
    the selected cities during the selected period,
    with X mm of rainfall.

Replace X with the actual calculated result.

Do not hardcode city names, values or conclusions.

Do not generate unsupported causal explanations.

Do not infer climate change from a limited six-year dataset.

Handle ties consistently.

Handle missing or insufficient data gracefully.

No additional AI API is necessary.

The insights should be rule-based, transparent and mathematically correct.

---

## 17. Independent verification of analytical results

Implement a separate validation script using Python and Pandas.

This is mandatory.

Independently calculate expected analytical results using the cleaned daily dataset.

Compare them against the actual PySpark-generated outputs.

Do not reuse Spark aggregation functions to calculate the independent expected values.

Verify at minimum:

- Monthly average temperature.
- Monthly maximum temperature.
- Monthly minimum temperature.
- Monthly total rainfall.
- Average daily rainfall.
- Monthly rainy-day count.
- Rainy-day percentage.
- Monthly average humidity.
- Seasonal average temperature.
- Seasonal total rainfall.
- Seasonal average humidity.
- City-wise average temperature.
- City-wise average humidity.
- Annual average temperature.
- Annual rainfall totals.
- Annual rainy-day count.
- Consecutive year-over-year changes.

Compare results using matching grouping keys.

Verify that no expected groups are missing and no unexpected groups exist.

Use appropriate absolute and relative floating-point tolerances.

Verify integer counts exactly.

### Validate cleaning independently

Use a manually constructed dataset with known expected outcomes.

Independently verify:

- Duplicate removal.
- Missing value rejection.
- Invalid humidity rejection.
- Negative rainfall rejection.
- Invalid temperature consistency rejection.
- Conflicting duplicate handling.
- Correct date conversion.
- Correct season assignment.
- Correct rainy-day threshold.
- Correct record count reconciliation.

Do not rely exclusively on the cleaned dataset to prove that the cleaning algorithm is correct.

### Validate dashboard calculations

Independently verify dashboard calculations for:

- All cities.
- One selected city.
- Multiple selected cities.
- One selected year.
- Multiple selected years.
- One selected season.
- Multiple selected seasons.
- Combined city, year and season filters.

Ensure weighted averages remain correct.

Save actual validation results in:

    data/validation/validation_results.csv

Also save a JSON summary containing:

- Total checks.
- Passed checks.
- Failed checks.
- Execution timestamp.
- Processing run identifier.
- Overall validation status.

If any validation fails, identify the root cause and fix the implementation.

Never modify the expected values merely to make incorrect tests pass.

---

## 18. Automated testing

Implement automated tests using Pytest.

Create a small manually calculated test dataset containing:

- Valid weather records.
- Exact duplicate records.
- Conflicting duplicate records.
- Missing temperature values.
- Missing rainfall values.
- Invalid humidity values.
- Negative rainfall.
- Invalid temperature relationships.
- Records across different months.
- Records across different seasons.
- Records across different years.
- Records from multiple cities.

Include unequal group sizes to detect incorrect average-of-averages calculations.

### Unit tests

Test:

- Dataset schema validation.
- Dataset downloader response handling.
- Duplicate handling.
- Missing value handling.
- Data cleaning.
- Date conversion.
- Season classification.
- Temperature range calculation.
- Rainy-day threshold.
- Monthly aggregation.
- Seasonal aggregation.
- Rainfall calculations.
- Humidity calculations.
- City comparison.
- Yearly trends.
- Year-over-year calculations.
- Weighted averages.
- Filter handling.
- Automatic insight generation.
- Record count reconciliation.

### Integration tests

Test:

- Actual dataset download.
- Actual HDFS connectivity.
- Actual dataset upload.
- Dataset download checksum verification.
- PySpark reading directly from HDFS.
- Writing cleaned Parquet data to HDFS.
- Writing analytical results to HDFS.
- Reading exported analytical results.
- Complete pipeline execution.
- Independent validation execution.

Mock external failures where appropriate for unit tests, but do not count mocked HDFS tests as proof that actual HDFS integration works.

### Dashboard tests

Test:

- Application startup.
- Navigation between all four pages.
- Default dashboard rendering.
- KPI accuracy.
- Filter updates.
- Chart updates.
- Data table updates.
- CSV downloads.
- Empty selection handling.
- Missing output files.
- HDFS connection failure.
- HDFS upload operation.
- Dataset preview operation.
- Pipeline execution control.
- Validation execution control.
- Loading indicators.
- Error messages.

Use Streamlit testing utilities where suitable.

Use browser-based testing if available in the Antigravity environment.

Actually open the application and inspect the rendered interface.

Check for broken layouts, missing charts, unreadable labels and non-functional controls.

Do not simply inspect the source code and assume the interface works.

### Testing rules

- Run the tests.
- Inspect actual results.
- Fix actual failures.
- Rerun affected tests.
- Run the full test suite before finalizing.
- Distinguish passed, failed, skipped and not-run tests.
- Do not fabricate passing results.
- Do not disable tests to hide implementation problems.
- Do not leave important failures unresolved without explicitly identifying them.

---

## 19. Error handling and reliability

Implement robust but simple error handling.

The application must handle:

- Internet unavailable.
- Historical weather API unavailable.
- Invalid API response.
- API rate limits.
- Missing local dataset.
- Invalid dataset schema.
- Missing required columns.
- Empty dataset.
- Entire dataset rejected during cleaning.
- Hadoop not installed.
- Hadoop services not running.
- Incorrect NameNode address.
- HDFS safe mode.
- HDFS permission problems.
- HDFS upload failure.
- Missing HDFS files.
- Spark initialization failure.
- Spark execution failure.
- Missing analytical output files.
- Corrupted output files.
- Empty dashboard filter results.
- Failed validation.
- Stale validation results.
- Insufficient data for trend analysis.

Display understandable error messages.

Avoid exposing unnecessary stack traces in the dashboard.

Preserve detailed technical errors in log files.

Do not silently ignore exceptions.

Do not show an operation as successful if it failed.

Avoid unsafe shell command construction.

Do not execute arbitrary user-supplied terminal commands.

Use pathlib or appropriate path handling throughout the project.

Ensure commands work from the documented project directory.

Make the application restartable and repeatable.

Running the pipeline more than once must not accidentally duplicate analytical records.

---

## 20. Recommended project structure

Use the following structure while keeping the implementation manageable:

    ClimateScope/
    |
    |-- app.py
    |-- config.py
    |-- requirements.txt
    |-- README.md
    |-- .gitignore
    |
    |-- pages/
    |   |-- 1_Weather_Analytics.py
    |   |-- 2_HDFS_Explorer.py
    |   |-- 3_Data_Quality.py
    |
    |-- src/
    |   |-- __init__.py
    |   |-- download_data.py
    |   |-- hdfs_utils.py
    |   |-- spark_pipeline.py
    |   |-- analytics.py
    |   |-- dashboard_utils.py
    |   |-- insights.py
    |   |-- validate_results.py
    |
    |-- scripts/
    |   |-- setup_environment.sh
    |   |-- setup_hadoop.sh
    |   |-- start_hadoop.sh
    |   |-- hdfs_demo.sh
    |   |-- run_pipeline.sh
    |   |-- run_app.sh
    |   |-- run_tests.sh
    |
    |-- data/
    |   |-- raw/
    |   |-- output/
    |   |-- validation/
    |
    |-- tests/
    |   |-- fixtures/
    |   |-- test_cleaning.py
    |   |-- test_analytics.py
    |   |-- test_filters.py
    |   |-- test_validation.py
    |   |-- test_hdfs_integration.py
    |
    |-- logs/
    |
    |-- docs/
    |   |-- AI_PROMPTS.md
    |
    |-- .streamlit/
        |-- config.toml

Adjust the structure only when necessary to improve simplicity or correctness.

Do not create unnecessary abstraction layers.

Avoid excessive classes when simple functions are sufficient.

Do not duplicate analytical logic across multiple dashboard pages.

Keep configuration centralized.

Use meaningful function names and concise comments for important logic.

---

## 21. Configuration and dependency management

Centralize configurable settings in config.py and environment variables where appropriate.

Include:

- HDFS NameNode address.
- HDFS base directory.
- Dataset date range.
- City configuration.
- Timezone.
- Rainy-day threshold.
- Spark master.
- Spark memory configuration.
- Local data paths.
- Output paths.
- API timeouts.
- Retry limits.
- Application port.

Ensure all modules use the same configuration.

Do not hardcode contradictory values across different files.

Create a Python virtual environment.

Install only required dependencies.

Pin mutually compatible versions after testing.

Do not use unnecessary libraries.

Never install packages globally when a virtual environment is sufficient.

Keep the application completely local.

Do not require API keys, paid services or external accounts.

---

## 22. Minimal AI-assisted development log

Create:

    docs/AI_PROMPTS.md

Keep this file concise and focused on actual development evidence.

Record genuine AI assistance involving:

- Hadoop integration design.
- PySpark code generation.
- Data cleaning.
- Analytical calculations.
- Debugging actual failures.
- Spark optimization.
- Plotly dashboard implementation.
- Independent verification.

For each recorded interaction, include:

- AI tool used.
- Actual prompt.
- Relevant suggestion.
- Implementation decision.
- Verification performed.
- Any correction required.

Record this master prompt as a ChatGPT-assisted planning prompt supplied by the user.

Record actual Antigravity development interactions separately.

Do not invent ChatGPT coding or debugging interactions.

Do not fabricate problems that were never encountered.

Do not create lengthy academic explanations.

The purpose of this file is simply to preserve authentic development evidence.

---

## 23. Installation and execution

Create a concise but complete technical README.md.

Include:

- Project description.
- Technology stack.
- Prerequisites.
- Windows and WSL2 requirements.
- Environment setup.
- Java configuration.
- Hadoop setup.
- Starting Hadoop.
- Python virtual environment creation.
- Dependency installation.
- Dataset downloading.
- HDFS dataset uploading.
- Executing the PySpark pipeline.
- Running independent validation.
- Starting the application.
- Running automated tests.
- Common troubleshooting steps.
- Safely stopping Hadoop services.

Provide exact commands that correspond to the actual generated project.

### Desired normal execution workflow

After initial setup, the application should be executable through a simple sequence similar to:

    bash scripts/start_hadoop.sh

    python -m src.download_data

    bash scripts/run_pipeline.sh

    python -m src.validate_results

    bash scripts/run_app.sh

The pipeline script should ensure the actual local weather dataset is uploaded to HDFS before Spark reads it.

The application should normally be accessible at:

    http://localhost:8501

Provide a simple optional startup script if it genuinely reduces the number of manual execution steps.

Do not hide errors behind automated scripts.

Make scripts safe to rerun.

Ensure scripts do not unnecessarily reinstall dependencies or redownload existing datasets.

---

## 24. Development execution workflow

Follow these phases in order.

### Phase 1: Environment inspection

- Inspect the existing workspace.
- Check Windows and WSL2 availability.
- Check Python.
- Check Java.
- Check Hadoop.
- Check Spark.
- Verify dependency compatibility.
- Identify missing prerequisites.
- Create a concise implementation plan.

Do not stop after generating the plan.

### Phase 2: Dataset acquisition

- Create the project structure.
- Implement the downloader.
- Download actual historical weather data.
- Validate the response.
- Consolidate the dataset.
- Verify the schema.
- Verify actual record counts.
- Save data provenance information.

### Phase 3: Hadoop integration

- Configure actual HDFS integration.
- Start Hadoop services where permitted.
- Verify NameNode and DataNode connectivity.
- Create project directories.
- Upload the actual dataset.
- Execute required Hadoop commands.
- Download and verify the uploaded dataset.
- Confirm Spark can access the HDFS dataset.

### Phase 4: PySpark implementation

- Create the SparkSession.
- Implement explicit schema loading.
- Implement data quality inspection.
- Implement data cleaning.
- Implement data transformation.
- Implement all six analytical operations.
- Save cleaned data to HDFS.
- Save analytical results to HDFS.
- Export visualization-ready results.

### Phase 5: Analytical verification

- Implement independent Pandas verification.
- Create known-answer test fixtures.
- Test cleaning rules.
- Test all analytical formulas.
- Test weighted averages.
- Test filter combinations.
- Compare actual results.
- Fix incorrect calculations.

### Phase 6: Dashboard development

- Implement the overview page.
- Implement the weather analytics page.
- Implement the HDFS Explorer page.
- Implement the data quality and validation page.
- Implement functional filters.
- Implement actual Plotly charts.
- Implement CSV downloads.
- Implement dynamic insights.
- Implement pipeline and validation controls.
- Implement robust error handling.

### Phase 7: End-to-end testing

- Start the actual application.
- Open the application in a browser.
- Test all pages.
- Test all buttons.
- Test all filters.
- Verify all charts.
- Verify KPI values against independent calculations.
- Test HDFS operations from the interface.
- Test pipeline execution.
- Test validation execution.
- Test failure scenarios.
- Fix UI and backend issues.
- Rerun all tests.

### Phase 8: Final technical review

- Inspect the complete codebase.
- Remove unused imports.
- Remove dead code.
- Remove unnecessary dependencies.
- Remove placeholder implementations.
- Verify execution scripts.
- Verify configuration consistency.
- Verify that actual HDFS integration is not simulated.
- Verify analytical accuracy.
- Verify that the application restarts correctly.
- Verify that repeated processing does not duplicate data.
- Confirm that every mandatory feature is implemented.
- Complete the technical README.
- Preserve actual test results and AI development evidence.

Do not create academic reports, reflection documents, video scripts or viva preparation documents.

Spend development effort on making the application work correctly.

---

## 25. Strict final acceptance criteria

Do not consider the application complete until the following conditions have been implemented and actually verified wherever the environment permits.

### Dataset

- Actual historical weather dataset is available.
- Temperature records are available.
- Rainfall records are available.
- Humidity records are available.
- All five configured cities are represented.
- Actual dataset coverage is calculated.
- Dataset provenance is available.
- Dataset schema is valid.

### Hadoop

- Hadoop HDFS is genuinely functional.
- NameNode is accessible.
- DataNode is active.
- Dataset is stored in HDFS.
- Hadoop operations execute successfully.
- Uploaded and downloaded datasets match.
- Spark reads directly from HDFS.
- Processed results are stored in HDFS.

### PySpark

- SparkSession initializes successfully.
- Raw dataset loads successfully.
- Data cleaning works.
- Data transformation works.
- Duplicate handling works.
- Invalid record handling works.
- Season classification is correct.
- Rainy-day calculation is correct.
- All six analytical operations execute successfully.
- Analytical results are mathematically correct.
- Output files are generated correctly.

### Dashboard

- Application starts successfully.
- All four pages render correctly.
- All navigation controls work.
- All applicable KPI cards display actual results.
- All charts display actual results.
- City filters work.
- Year filters work.
- Season filters work.
- Reset filters works.
- Empty selections are handled.
- CSV downloads work.
- Dynamic insights are correct.
- HDFS status is genuine.
- HDFS operations work.
- Pipeline execution controls work.
- Validation execution controls work.
- Data quality information is correct.
- Dashboard results refresh after successful processing.
- Previous successful results are preserved after processing failure.

### Validation

- Independent validation script executes.
- Spark outputs are compared against independent expected values.
- Cleaning rules are tested against known-answer fixtures.
- Weighted averages are verified.
- Filter combinations are verified.
- Actual test results are stored.
- Test failures are investigated and fixed.
- Unexecuted tests are not reported as passing.

### Reliability

- No fake results.
- No fake Hadoop connection.
- No hardcoded analytical values.
- No placeholder charts.
- No non-functional buttons.
- No incomplete core TODO implementations.
- No silently ignored exceptions.
- No accidental local filesystem fallback.
- No duplicated data after repeated processing.
- No unsupported claims about analytical findings.
- No unnecessary services or dependencies.

### Execution

- Setup instructions are accurate.
- Dependencies are compatible.
- Required execution scripts work.
- Application can be restarted successfully.
- Application is understandable and manageable.
- Technical limitations are clearly identified.

A visually attractive interface alone is not sufficient.

The complete data flow from actual dataset acquisition through HDFS, PySpark processing, analytical storage, independent validation and dashboard visualization must work.

---

## 26. Final response after implementation

After completing the actual implementation, provide a concise technical completion summary containing:

1. Completed application features.
2. Final project directory structure.
3. Exact installation commands.
4. Exact commands to start the application.
5. Dataset source.
6. Actual dataset record counts.
7. Actual HDFS integration status.
8. Actual PySpark processing status.
9. Six implemented analytical operations.
10. Dashboard screenshots captured from the running application, if available.
11. Automated test results.
12. Independent validation results.
13. Known limitations.
14. Any unresolved environment-specific blockers.
15. Remaining manual actions, if genuinely necessary.

Do not claim successful execution of anything that could not actually be tested.

Do not claim the project is fully complete if a mandatory technical requirement remains unimplemented or unverified.

If permissions, internet access, WSL availability or other external conditions prevent an operation, clearly identify the blocker and provide exact resolution instructions.

Continue implementing and testing everything else that can be completed safely.

## FINAL INSTRUCTION

Your priority is to BUILD, RUN, TEST, DEBUG and VERIFY the complete application.

Do not stop after planning.

Do not merely provide instructions or code snippets.

Create the actual files in the workspace.

Execute the actual application.

Fix discovered problems.

Keep the solution as simple as possible while satisfying every mandatory technical requirement.

Prefer correctness, reliability, maintainability and functional completeness over unnecessary sophistication.

Do not generate academic submission documents.

Begin the actual implementation now.
## Expanded hourly ERA5 upgrade

- Preserve the original daily demo and add a configurable hourly profile for 50 GeoNames-verified Indian cities and 2016–2025 Asia/Kolkata dates. Complete scope is 4,383,600 hourly records and 182,650 complete city-days.
- Cache verified city-year CSV batches with SHA-256, units, model and coordinates. Resume within Open-Meteo weighted quotas. Require an explicit flag to process a partial snapshot and report its actual coverage.
- Store source, quarantined hours, cleaned hourly Parquet, day completeness, daily Parquet and six analyses in a separate HDFS namespace. Retain earlier successful runs and the daily demo.
- Use Spark window functions for hourly conflict detection and Spark aggregates for daily measurements. Include only city-days with 24 valid hours in weather analytics. Hourly extrema come from the individual hourly temperatures.
- Display genuine dataset counts, coverage, storage, Spark measurements and HDFS block information within the four existing dashboard pages. Retain filters and CSV downloads.
- Independently validate the hourly aggregation in bounded Pandas batches and verify the six analyses, weighted filters and fixture cases. Record actual acquisition, Spark, benchmarking and test evidence in TASKS.md.
