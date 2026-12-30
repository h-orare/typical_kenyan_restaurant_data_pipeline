# Restaurant Pipeline

An end-to-end data pipeline on Azure and Databricks for a Kenyan restaurant chain with 94 branches. It brings till orders and three delivery apps into one place and answers seven questions that managers ask.

> **What is real and what is not.** The menu, prices and branches are based on public data from a real restaurant chain, anonymized. **Customers, orders and reviews are synthetic**, so the results show what the pipeline can do, not how any business performs. This is a portfolio project, not affiliated with any company named here.

## The business case

Orders reach the chain through its tills (POS), Glovo, Uber Eats and Bolt Food, and each source describes an order in its own way. Until they are combined, nobody can compare branches or channels, or notice that an app has gone quiet during lunch.

| Who asks | Question | Decision it supports |
|---|---|---|
| Finance director | What does each branch earn, net of tax and app commission, and through which channel? | Is the investment in a branch paying off? |
| Operations manager | Which types of location earn the most per branch per day? | Where to open next |
| Operations manager | Which days and hours are busiest? | How many staff to schedule |
| Operations manager | Is a branch or an app far from its normal level right now? | Send staff, or check for a fault |
| Marketing manager | Which items, combos and categories sell best at each branch? | What to promote, and where |
| Marketing manager | How many customers are new, and how many come back? | Win new customers or keep existing ones |
| Quality manager | What do customers praise and complain about? | Training, suppliers and talks with the apps |

## What I built

![Architecture](diagrams/01_architecture.png)

- **Batch:** two years of history (1 million orders, 2.5 million order lines) plus customers, menu, branches and reviews, from Azure SQL through Lakeflow Connect.
- **Streaming:** simulated live orders in four different JSON formats, through Azure Event Hubs.
- **Bronze, silver, gold:** raw data is kept as it arrived, then cleaned and linked, then shaped into six tables built around the seven questions.
- **Data quality:** duplicate orders are removed. Orders with an unknown branch, an unknown item or a wrong total go to a quarantine table, with the reason.
- **AI on reviews:** a language model reads 5,000 reviews in English, Swahili and Sheng and lists what each customer praises or criticises. Checked against an answer key, it got 93% of English, 91% of Swahili and 85% of Sheng reviews exactly right.
- **Orchestration:** two Databricks jobs, one for the daily tables and one for live orders. I ran them by hand. In production they would run nightly and about every 10 minutes.

**Tools:** Python, SQL, PySpark, Azure SQL Database, Azure Event Hubs, Databricks (Lakeflow Connect, Spark Declarative Pipelines, Unity Catalog, Jobs, AI Functions, AI/BI dashboards)

## What it answers

One dashboard, with a page for each manager.

### Finance director
Mall branches earn the most per day, about KES 28,700 net each, just ahead of street branches. The tills bring in about three quarters of net revenue (1 to 25 December 2026).

![Finance page](dashboards/Finance_director.png)

### Operations manager
Live orders sit beside the normal level for that weekday and hour. In this test I silenced Glovo at 1 PM. The page shows no Glovo orders where about 20 are normal, although total orders look healthy.

![Operations page](dashboards/OPS_Manager.png)

### Marketing manager
In November 2026, 12,142 customers came back and 364 were new. A returning customer spent KES 5,753 in the month, against KES 3,673 for a new one.

![Marketing page](dashboards/Marketing_Manager.png)

### Quality manager
Food quality is both the most praised and the most criticised topic. Between 17% and 20% of the reviews of each app's orders complain about delivery.

![Quality page](dashboards/Quality_Manager.png)

## Limits

- Net revenue is not profit, because there are no costs. The 15% app commission is an estimate.
- Next steps would be sales targets per branch, a sales forecast and a live view of orders still being prepared.

## Where to look

| Folder | Contents |
|---|---|
| `clean_data`, `synthetic_data` | Anonymized menu and branches, and the synthetic data. The two order files are too large for GitHub, so run `data_generators/02_generate_orders.py` to recreate them |
| `data_generators` | Scripts that made the synthetic customers, orders and reviews |
| `azure_sql` | Source tables and the script that loads them |
| `live_orders` | Live order sender and the streaming ingestion |
| `silver`, `gold` | Pipeline code for each layer |
| `diagrams` | Architecture and data models |
| `dashboards` | Dashboard file and screenshots |
