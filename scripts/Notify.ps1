param([Parameter(Mandatory=$true)][string]$Payload)
$ErrorActionPreference = 'Stop'
$data = Get-Content -LiteralPath $Payload -Raw | ConvertFrom-Json
$appKey = 'HKCU:\Software\Classes\AppUserModelId\ShlumStreet'
if (-not (Test-Path -LiteralPath $appKey)) {
    New-Item -Path $appKey -Force | Out-Null
    New-ItemProperty -LiteralPath $appKey -Name DisplayName -Value 'ShlumStreet' -PropertyType String -Force | Out-Null
}
[Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] | Out-Null
[Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom.XmlDocument, ContentType = WindowsRuntime] | Out-Null
$xml = New-Object Windows.Data.Xml.Dom.XmlDocument
$title = [System.Security.SecurityElement]::Escape($data.title)
$body = [System.Security.SecurityElement]::Escape($data.body)
$url = [System.Security.SecurityElement]::Escape($data.url)
$xml.LoadXml("<toast activationType='protocol' launch='$url'><visual><binding template='ToastGeneric'><text>$title</text><text>$body</text></binding></visual></toast>")
$toast = [Windows.UI.Notifications.ToastNotification]::new($xml)
[Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier('ShlumStreet').Show($toast)
