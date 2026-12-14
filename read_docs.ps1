
$xmlPath = "c:\Users\HP\OneDrive\Desktop\DATABRICS\sh_unzipped\word\document.xml"
[xml]$xml = [System.IO.File]::ReadAllText($xmlPath, [System.Text.Encoding]::UTF8)
$nodes = $xml.document.body.SelectNodes(".//*[local-name()='t']")
Write-Output "=== START HERE ==="
$nodes | ForEach-Object { $_.InnerText }

$xmlPath2 = "c:\Users\HP\OneDrive\Desktop\DATABRICS\cs_unzipped\word\document.xml"
[xml]$xml2 = [System.IO.File]::ReadAllText($xmlPath2, [System.Text.Encoding]::UTF8)
$nodes2 = $xml2.document.body.SelectNodes(".//*[local-name()='t']")
Write-Output "=== CASE STUDY ==="
$nodes2 | ForEach-Object { $_.InnerText }
