$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$products = Import-Csv data/raw/products.csv
$stores = Import-Csv data/raw/stores.csv
$customers = Import-Csv data/raw/customers.csv
$transactions = Import-Csv data/raw/transaction.csv
$expected = Import-Csv data/expected/Final_data.csv
if ($customers[0].PSObject.Properties.Name -join ',' -ne 'customer_id') { throw 'Check customer privacy' }
if ($transactions.Count -ne 30 -or $expected.Count -ne 30) { throw 'Unexpected sample size' }
foreach ($t in $transactions) {
    $p = @($products.Where({$_.product_id -eq $t.product_id}))
    $s = @($stores.Where({$_.store_id -eq $t.store_id}))
    $r = @($expected.Where({$_.transaction_date -eq $t.transaction_date -and $_.product_id -eq $t.product_id -and $_.store_id -eq $t.store_id}))
    if ($p.Count -ne 1 -or $s.Count -ne 1 -or $r.Count -ne 1 -or $customers.customer_id -notcontains $t.customer_id) { throw "Join failed for $($t.transaction_id)" }
    $amount = [decimal]$p[0].price * [int]$t.quantity
    $row = $r[0]
    if ($row.product_name -ne $p[0].product_name -or $row.category -ne $p[0].category -or $row.store_name -ne $s[0].store_name -or $row.location -ne $s[0].location -or $row.total_quantity_sold -ne $t.quantity -or $row.number_of_transactions -ne '1' -or [decimal]$row.total_sales_amount -ne $amount -or [decimal]$row.average_transaction_value -ne $amount) { throw "Mismatch for $($t.transaction_id)" }
}
'All 30 transactions match the reference extract.'
