param(
    [Parameter(Mandatory)][ValidatePattern('^[a-z0-9]{3,24}$')][string]$Account,
    [Parameter(Mandatory)][ValidatePattern('^[a-z0-9-]{3,63}$')][string]$Container
)
$ErrorActionPreference = 'Stop'
& "$PSScriptRoot/verify.ps1"
foreach ($name in 'raw/customers','raw/products','raw/stores','raw/transaction','expected/Final_data') {
    az storage blob upload --auth-mode login --account-name $Account --container-name $Container --file "$PSScriptRoot/data/$name.csv" --name "retail-sales/$name.csv" --overwrite false --only-show-errors
    if ($LASTEXITCODE -ne 0) { throw "Upload failed for $name" }
}
"Notebook root = abfss://$Container@$Account.dfs.core.windows.net/retail-sales"
