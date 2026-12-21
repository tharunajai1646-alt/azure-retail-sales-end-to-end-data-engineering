# Power BI report

Open a copy of Visual Data.pbix in Power BI Desktop. For a local refresh, point the Final_data query at data/expected/Final_data.csv. For the Delta pipeline, use a Databricks SQL warehouse with read access to the Gold path. In Power BI use the Azure Databricks connector with the warehouse hostname and HTTP path. Select a registered Gold table or view. If needed, create a view in a writable schema with the SQL below, replacing the placeholders.

~~~sql
CREATE VIEW retail_gold_sales_summary AS
SELECT * FROM delta.`abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/retail-sales/gold/retail_gold_cleaned/`;
~~~

 Keep the table name Final_data. Use Date for transaction_date and fixed decimal for amounts.

The supplied report shows sales over time, sales by location and product, and average transaction value by category. Its average card and category chart sum row averages. Replace that field in both visuals with the last measure below. Add each measure separately.

~~~dax
Sales = SUM(Final_data[total_sales_amount])

Transactions = SUM(Final_data[number_of_transactions])

Units = SUM(Final_data[total_quantity_sold])

Average Transaction Value = DIVIDE([Sales], [Transactions])
~~~

With all filters cleared, the average card should show 4,485.69. A bar chart makes category averages easier to compare because averages do not add up to a whole.

