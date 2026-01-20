Add-Type -AssemblyName Microsoft.Data.Sqlite
param([string]$Path)
$connection = [Microsoft.Data.Sqlite.SqliteConnection]::new("Data Source=$Path")
$connection.Open()
$cmd = $connection.CreateCommand()
$cmd.CommandText = "SELECT name FROM sqlite_master WHERE type='table';"
$reader = $cmd.ExecuteReader()
Write-Host "Tables:";
while($reader.Read()) { Write-Host " - " $reader.GetString(0) }
$reader.Close()

foreach($tbl in @('transport_queue','transport_topic','transport_queue_subscription','transport_message','transport_scheduled_message')) {
    $cmd.CommandText = "SELECT count(*) FROM $tbl;"
    try { $count = $cmd.ExecuteScalar(); Write-Host "$tbl rows: $count" }
    catch { Write-Host "$tbl not found" }
}
$connection.Close()
