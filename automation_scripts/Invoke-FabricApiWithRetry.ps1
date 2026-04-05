<#
.SYNOPSIS
    Shared throttling-aware wrappers for Fabric REST API and OneLake Storage API calls.

.DESCRIPTION
    Dot-source this file to get retry-enabled API call functions that handle HTTP 429
    (Too Many Requests) responses per the Fabric throttling specification.
    See: https://learn.microsoft.com/en-us/rest/api/fabric/articles/throttling

    Provides four functions:
    - Invoke-FabricRestMethodWithRetry      (wraps Invoke-RestMethod, returns parsed content)
    - Invoke-FabricWebRequestWithRetry       (wraps Invoke-WebRequest, returns full response)
    - Invoke-FabricRestMethodWithPagination  (auto-follows continuationToken for list APIs)
    - Get-FabricErrorDetails                  (extracts structured error info from API exceptions)

.EXAMPLE
    . "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"
    $result = Invoke-FabricRestMethodWithRetry -Uri $url -Headers $headers
    $all   = Invoke-FabricRestMethodWithPagination -Uri $url -Headers $headers -RefreshHeaders $refresh
#>

function Get-FabricErrorDetails {
    <#
    .SYNOPSIS
        Extracts structured error details from a Fabric API error response.
    .DESCRIPTION
        When Invoke-RestMethod or Invoke-WebRequest fails, the Fabric API returns a JSON
        error body with errorCode, message, moreDetails, relatedResource, and requestId.
        This function extracts and formats that information from the exception record.
        See: https://learn.microsoft.com/en-us/rest/api/fabric/core/onelake-shortcuts/create-shortcut?tabs=HTTP#errorresponse
    .OUTPUTS
        String with formatted error details, or the original exception message if parsing fails.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)]
        [System.Management.Automation.ErrorRecord]$ErrorRecord
    )

    $statusCode = $null
    $errorBody = $null
    $rawBody = $null

    # Extract HTTP status code
    if ($ErrorRecord.Exception.Response) {
        $statusCode = [int]$ErrorRecord.Exception.Response.StatusCode
    }

    # Try to get the response body from ErrorDetails (PowerShell 7+)
    try {
        if ($ErrorRecord.ErrorDetails -and $ErrorRecord.ErrorDetails.Message) {
            $rawBody = $ErrorRecord.ErrorDetails.Message
            $errorBody = $rawBody | ConvertFrom-Json -ErrorAction Stop
        }
    }
    catch {
        # JSON parsing failed — fall through to response body fallback
    }

    # Fallback for PowerShell 7+: read the body from HttpResponseMessage.Content when ErrorDetails is empty
    if (-not $errorBody -and $ErrorRecord.Exception.Response) {
        try {
            if ($ErrorRecord.Exception.Response.Content) {
                $rawBody = $ErrorRecord.Exception.Response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                if ($rawBody) {
                    $errorBody = $rawBody | ConvertFrom-Json -ErrorAction Stop
                }
            }
        }
        catch {
            # Body read/parsing failed — fall through to legacy stream fallback
        }
    }

    # Legacy fallback for WebResponse-based exceptions
    if (-not $errorBody -and $ErrorRecord.Exception.Response) {
        try {
            if ($ErrorRecord.Exception.Response.PSObject.Methods['GetResponseStream']) {
                $stream = $ErrorRecord.Exception.Response.GetResponseStream()
                if ($stream) {
                    if ($stream.CanSeek) {
                        $stream.Position = 0
                    }

                    $reader = [System.IO.StreamReader]::new($stream)
                    try {
                        $rawBody = $reader.ReadToEnd()
                    }
                    finally {
                        $reader.Dispose()
                    }

                    if ($rawBody) {
                        $errorBody = $rawBody | ConvertFrom-Json -ErrorAction Stop
                    }
                }
            }
        }
        catch {
            # Body read/parsing failed — fall through to generic message
        }
    }

    if ($errorBody) {
        $parts = @()
        if ($statusCode) { $parts += "HTTP $statusCode" }
        if ($errorBody.errorCode) { $parts += "ErrorCode: $($errorBody.errorCode)" }
        if ($errorBody.message) { $parts += "Message: $($errorBody.message)" }
        if ($errorBody.moreDetails) {
            foreach ($detail in $errorBody.moreDetails) {
                $detailStr = ""
                if ($detail.errorCode) { $detailStr += "[$($detail.errorCode)] " }
                if ($detail.message) { $detailStr += $detail.message }
                if ($detailStr) { $parts += "Detail: $($detailStr.Trim())" }
            }
        }
        if ($errorBody.requestId) { $parts += "RequestId: $($errorBody.requestId)" }

        return $parts -join ' | '
    }

    # Fallback: return raw body when available, otherwise status code + original exception message
    if ($statusCode -and $rawBody) {
        return "HTTP $statusCode | ResponseBody: $($rawBody.Trim())"
    }
    if ($rawBody) {
        return "ResponseBody: $($rawBody.Trim())"
    }
    if ($statusCode) {
        return "HTTP $statusCode | $($ErrorRecord.Exception.Message)"
    }
    return $ErrorRecord.Exception.Message
}

function Invoke-FabricRestMethodWithPagination {
    <#
    .SYNOPSIS
        Calls a paginated Fabric list API and returns all results across all pages.
    .DESCRIPTION
        Fabric list APIs (e.g., List Workspaces, List Items) use continuationToken-based
        pagination. This function follows continuationUri/continuationToken until all pages
        are retrieved, accumulating .value arrays into a single result.
        See: https://learn.microsoft.com/en-us/rest/api/fabric/articles/pagination
    .OUTPUTS
        Hashtable with a single 'value' key containing all items across all pages.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)]
        [string]$Uri,

        [Parameter(Mandatory = $true)]
        [hashtable]$Headers,

        [Parameter(Mandatory = $false)]
        [int]$MaxRetries = 5,

        [Parameter(Mandatory = $false)]
        [scriptblock]$RefreshHeaders = $null,

        [Parameter(Mandatory = $false)]
        [int]$MaxPages = 100
    )

    $all_values = @()
    $current_url = $Uri
    $page = 0

    do {
        $page++
        if ($page -gt $MaxPages) {
            Write-Warning "Pagination safety limit reached ($MaxPages pages). Returning results collected so far."
            break
        }

        $response = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $current_url -Headers $Headers -MaxRetries $MaxRetries -RefreshHeaders $RefreshHeaders

        if ($response.value) {
            $all_values += $response.value
        }

        # Follow continuationUri if present, otherwise build from continuationToken
        if ($response.continuationUri) {
            $current_url = $response.continuationUri
            Write-Output "Pagination: fetching page $($page + 1)..."
        }
        elseif ($response.continuationToken) {
            $separator = if ($Uri.Contains('?')) { '&' } else { '?' }
            $current_url = $Uri + $separator + "continuationToken=$($response.continuationToken)"
            Write-Output "Pagination: fetching page $($page + 1)..."
        }
        else {
            $current_url = $null
        }
    } while ($current_url)

    if ($page -gt 1) {
        Write-Output "Pagination complete: retrieved $($all_values.Count) item(s) across $page page(s)."
    }

    return @{ value = $all_values }
}

function Invoke-FabricRestMethodWithRetry {
    <#
    .SYNOPSIS
        Wraps Invoke-RestMethod with automatic retry on HTTP 429 (throttling).
    .DESCRIPTION
        Calls a REST API and retries when the API returns HTTP 429 (Too Many Requests).
        Respects the Retry-After header; falls back to exponential backoff if absent.
        Optionally refreshes auth headers before each retry via a scriptblock.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)]
        [string]$Uri,

        [Parameter(Mandatory = $false)]
        [string]$Method = 'GET',

        [Parameter(Mandatory = $true)]
        [hashtable]$Headers,

        [Parameter(Mandatory = $false)]
        [object]$Body = $null,

        [Parameter(Mandatory = $false)]
        [string]$ContentType = $null,

        [Parameter(Mandatory = $false)]
        [int]$MaxRetries = 5,

        [Parameter(Mandatory = $false)]
        [scriptblock]$RefreshHeaders = $null
    )

    $attempt = 0
    $baseDelay = 5  # seconds, used as fallback when Retry-After header is absent

    while ($true) {
        $attempt++
        try {
            $params = @{
                Method  = $Method
                Uri     = $Uri
                Headers = $Headers
            }
            if ($null -ne $Body) { $params['Body'] = $Body }
            if ($ContentType) { $params['ContentType'] = $ContentType }

            return Invoke-RestMethod @params
        }
        catch {
            $statusCode = $null
            if ($_.Exception.Response) {
                $statusCode = [int]$_.Exception.Response.StatusCode
            }

            if ($statusCode -eq 429 -and $attempt -le $MaxRetries) {
                $retryAfter = Get-RetryAfterFromResponse -Response $_.Exception.Response -BaseDelay $baseDelay -Attempt $attempt
                Write-Warning "API throttled (HTTP 429). Waiting $retryAfter seconds before retry $attempt/$MaxRetries... (URL: $Uri)"
                Start-Sleep -Seconds $retryAfter

                # Refresh auth headers if a scriptblock was provided
                if ($RefreshHeaders) {
                    $Headers = & $RefreshHeaders
                }
            }
            else {
                # Enrich the error with structured Fabric API details before rethrowing
                $details = Get-FabricErrorDetails -ErrorRecord $_
                throw "$Method $Uri failed: $details"
            }
        }
    }
}

function Invoke-FabricWebRequestWithRetry {
    <#
    .SYNOPSIS
        Wraps Invoke-WebRequest with automatic retry on HTTP 429 (throttling).
    .DESCRIPTION
        Same retry logic as Invoke-FabricRestMethodWithRetry but returns the full
        WebResponseObject (headers, status code, etc.) instead of parsed content.
        Useful when you need response headers like Location.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)]
        [string]$Uri,

        [Parameter(Mandatory = $false)]
        [string]$Method = 'GET',

        [Parameter(Mandatory = $true)]
        [hashtable]$Headers,

        [Parameter(Mandatory = $false)]
        [object]$Body = $null,

        [Parameter(Mandatory = $false)]
        [string]$ContentType = $null,

        [Parameter(Mandatory = $false)]
        [switch]$UseBasicParsing,

        [Parameter(Mandatory = $false)]
        [int]$MaxRetries = 5,

        [Parameter(Mandatory = $false)]
        [scriptblock]$RefreshHeaders = $null
    )

    $attempt = 0
    $baseDelay = 5

    while ($true) {
        $attempt++
        try {
            $params = @{
                Method  = $Method
                Uri     = $Uri
                Headers = $Headers
            }
            if ($null -ne $Body) { $params['Body'] = $Body }
            if ($ContentType) { $params['ContentType'] = $ContentType }
            if ($UseBasicParsing) { $params['UseBasicParsing'] = $true }

            return Invoke-WebRequest @params
        }
        catch {
            $statusCode = $null
            if ($_.Exception.Response) {
                $statusCode = [int]$_.Exception.Response.StatusCode
            }

            if ($statusCode -eq 429 -and $attempt -le $MaxRetries) {
                $retryAfter = Get-RetryAfterFromResponse -Response $_.Exception.Response -BaseDelay $baseDelay -Attempt $attempt
                Write-Warning "API throttled (HTTP 429). Waiting $retryAfter seconds before retry $attempt/$MaxRetries... (URL: $Uri)"
                Start-Sleep -Seconds $retryAfter

                if ($RefreshHeaders) {
                    $Headers = & $RefreshHeaders
                }
            }
            else {
                # Enrich the error with structured Fabric API details before rethrowing
                $details = Get-FabricErrorDetails -ErrorRecord $_
                throw "$Method $Uri failed: $details"
            }
        }
    }
}

function Get-RetryAfterFromResponse {
    <#
    .SYNOPSIS
        Extracts the Retry-After value from an HTTP response, falling back to exponential backoff.
    .DESCRIPTION
        Handles both numeric seconds (e.g., "30") and HTTP-date (e.g., "Wed, 18 Feb 2026 12:00:00 GMT")
        formats per RFC 7231. Uses TryGetValues on HttpResponseHeaders (PowerShell 7+).
        Returns exponential backoff if the header is missing or unparseable.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $false)]
        $Response,

        [Parameter(Mandatory = $true)]
        [int]$BaseDelay,

        [Parameter(Mandatory = $true)]
        [int]$Attempt
    )

    $retryAfter = $null

    if ($Response -and $Response.Headers) {
        try {
            $headerValue = $null

            # PowerShell 7+: HttpResponseHeaders.TryGetValues
            if ($Response.Headers.PSObject.Methods['TryGetValues']) {
                $values = $null
                if ($Response.Headers.TryGetValues('Retry-After', [ref]$values)) {
                    $headerValue = ($values | Select-Object -First 1)
                }
            }
            # Fallback for WebHeaderCollection (PowerShell 5.1 / legacy WebResponse)
            elseif ($Response.Headers['Retry-After']) {
                $headerValue = $Response.Headers['Retry-After']
            }

            if ($headerValue) {
                # Try numeric seconds first (most common for 429 responses)
                $parsedInt = 0
                if ([int]::TryParse($headerValue, [ref]$parsedInt)) {
                    $retryAfter = $parsedInt
                }
                else {
                    # Try HTTP-date format (e.g., "Wed, 18 Feb 2026 12:00:00 GMT")
                    $parsedDate = [DateTime]::MinValue
                    if ([DateTime]::TryParse($headerValue, [ref]$parsedDate)) {
                        $retryAfter = [math]::Max(1, [int]($parsedDate.ToUniversalTime() - [DateTime]::UtcNow).TotalSeconds)
                    }
                }
            }
        }
        catch {
            # Header parsing failed — fall through to exponential backoff
        }
    }

    if (-not $retryAfter -or $retryAfter -le 0) {
        # Exponential backoff: 5s, 10s, 20s, 40s, 80s — capped at 120s
        $retryAfter = [math]::Min($BaseDelay * [math]::Pow(2, $Attempt - 1), 120)
    }

    return [int]$retryAfter
}
