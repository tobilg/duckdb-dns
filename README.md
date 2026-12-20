# DNS Extension for DuckDB

A DuckDB extension for performing DNS lookups and reverse DNS lookups, written in pure Rust using DuckDB's v2 C API through `duckdb-neo`.

## Features

- **Forward DNS Lookup**: Resolve hostnames to IPv4 addresses or other DNS record types
- **Reverse DNS Lookup**: Resolve IPv4 and IPv6 addresses to hostnames
- **Multiple Record Types**: Query A, AAAA, CNAME, MX, NS, PTR, SOA, SRV, TXT, CAA, CERT records
- **Configurable DNS Resolver**: Switch between DNS providers (Google, Cloudflare, Quad9) with instant configuration changes
- **Configurable Concurrency Limit**: Control the number of concurrent DNS requests to prevent TCP connection exhaustion (default: 50)
- **Configurable Cache Size**: Adjust the DNS cache size for optimal performance (default: 4096 entries)
- **Pure Rust Implementation**: No DuckDB build or C++ code required
- **Efficient DNS Resolution**: Uses hickory-resolver with built-in LRU cache and TTL support
- **NULL-safe**: Returns NULL on errors instead of throwing exceptions

## Installation

### From community extensions repository

Load the extension:

```sql
INSTALL dns FROM community;
LOAD dns;
```

## Functions

After loading the extension, descriptions, parameter names and types, examples, and categories are available through `duckdb_functions()`. Each overload has its own documentation:

```sql
SELECT function_name, parameters, parameter_types, return_type,
       description, examples, categories
FROM duckdb_functions()
WHERE list_contains(categories, 'dns')
ORDER BY function_name, len(parameters);
```

### `dns_lookup(hostname, [record_type])`

Performs a forward DNS lookup to resolve a hostname to its first IPv4 address, or to the first record of a specified DNS record type.

**Parameters:**
- `hostname` (VARCHAR): The hostname to resolve
- `record_type` (VARCHAR, optional): The DNS record type to query. Supported types: `A`, `AAAA`, `CNAME`, `MX`, `NS`, `PTR`, `SOA`, `SRV`, `TXT`, `CAA`, `CERT` 

**Returns:** VARCHAR - The first resolved record (IPv4 address if no record_type specified, or first record of specified type), or NULL on error

**Examples:**
```sql
-- Get first IPv4 address (default behavior)
SELECT dns_lookup('google.com');
-- Returns: 142.250.181.206 (or similar)

-- Get TXT record
SELECT dns_lookup('_dmarc.google.com', 'TXT');
-- Returns: v=DMARC1; p=reject; rua=mailto:mailauth-reports@google.com

-- Get MX record
SELECT dns_lookup('google.com', 'MX');
-- Returns: 10 smtp.google.com.

-- Get CNAME record
SELECT dns_lookup('www.github.com', 'CNAME');
-- Returns: github.com.
```

### `dns_lookup_all(hostname, [record_type])`

Performs a forward DNS lookup to resolve a hostname to all its IPv4 addresses, or to all records of a specified DNS record type.

**Parameters:**
- `hostname` (VARCHAR): The hostname to resolve
- `record_type` (VARCHAR, optional): The DNS record type to query. Supported types: `A`, `AAAA`, `CNAME`, `MX`, `NS`, `PTR`, `SOA`, `SRV`, `TXT`, `CAA`, `CERT` 

**Returns:** VARCHAR[] - An array of all resolved records (all IPv4 addresses if no record_type specified, or all records of specified type), or NULL on error

**Examples:**
```sql
-- Get all IPv4 addresses (default behavior)
SELECT dns_lookup_all('cloudflare.com');
-- Returns: [104.16.132.229, 104.16.133.229] (or similar)

-- Get all MX records
SELECT dns_lookup_all('google.com', 'MX');
-- Returns: [10 smtp.google.com.]

-- Get all TXT records
SELECT dns_lookup_all('google.com', 'TXT');
-- Returns: [v=spf1 include:_spf.google.com ~all, google-site-verification=..., ...]

-- Unnest to get individual records
SELECT unnest(dns_lookup_all('google.com', 'TXT')) as txt_record;
```

### `reverse_dns_lookup(ip_address)`

Performs a reverse DNS lookup to resolve an IPv4 or IPv6 address to a hostname.

**Parameters:**
- `ip_address` (VARCHAR): The IPv4 or IPv6 address to resolve. IPv4-mapped IPv6 addresses (e.g. `::ffff:8.8.8.8`) are looked up as their IPv4 address.

**Returns:** VARCHAR - The resolved hostname, or NULL on error

**Example:**
```sql
SELECT reverse_dns_lookup('8.8.8.8');
-- Returns: dns.google

SELECT reverse_dns_lookup('2001:4860:4860::8888');
-- Returns: dns.google
```

### `set_dns_config(preset)`

Updates the DNS resolver configuration for all subsequent DNS queries.

**Parameters:**
- `preset` (VARCHAR): The DNS resolver preset to use. Supported presets:
  - `'default'`: System default DNS servers
  - `'google'`: Google Public DNS (8.8.8.8, 8.8.4.4)
  - `'cloudflare'`: Cloudflare DNS (1.1.1.1, 1.0.0.1)
  - `'quad9'`: Quad9 DNS (9.9.9.9, 149.112.112.112)

**Returns:** VARCHAR - A success or error message

**Examples:**
```sql
-- Switch to Google Public DNS
SELECT set_dns_config('google');
-- Returns: DNS configuration updated to 'google'

-- Switch to Cloudflare DNS
SELECT set_dns_config('cloudflare');
-- Returns: DNS configuration updated to 'cloudflare'

-- All subsequent queries use the new configuration
SELECT dns_lookup('example.com');

-- Reset to system default
SELECT set_dns_config('default');
-- Returns: DNS configuration updated to 'default'

-- Invalid preset returns error
SELECT set_dns_config('invalid');
-- Returns: Unknown preset 'invalid'. Supported: default, google, cloudflare, quad9
```

### `set_dns_concurrency_limit(limit)`

Updates the concurrency limit for DNS lookup operations to prevent TCP connection exhaustion. This controls the maximum number of concurrent DNS requests that can run simultaneously across all DNS operations.

**Parameters:**
- `limit` (BIGINT): The maximum number of concurrent DNS requests (must be greater than 0)

**Returns:** VARCHAR - A success or error message

**Default:** 50 concurrent requests

**Examples:**
```sql
-- Set concurrency limit to 100 for systems with limited resources
SELECT set_dns_concurrency_limit(100);
-- Returns: Concurrency limit updated to 100

-- Set concurrency limit to 500 for high-throughput scenarios
SELECT set_dns_concurrency_limit(500);
-- Returns: Concurrency limit updated to 500

-- Reset to default (50)
SELECT set_dns_concurrency_limit(50);
-- Returns: Concurrency limit updated to 50

-- Invalid limit returns error
SELECT set_dns_concurrency_limit(0);
-- Returns: Concurrency limit must be greater than 0

-- All subsequent DNS lookups use the new limit
SELECT dns_lookup('example.com');
SELECT reverse_dns_lookup('8.8.8.8');
```

**Note:** This setting applies globally to all DNS lookup operations and takes effect immediately. The concurrency limit helps prevent TCP connection exhaustion on systems performing large-scale DNS queries.

### `set_dns_cache_size(size)`

Updates the DNS cache size for the resolver. The cache stores DNS query results to improve performance by avoiding repeated lookups for the same queries. Each cache entry stores the results for a unique DNS query (hostname + record type combination).

**Parameters:**
- `size` (BIGINT): The maximum number of cached DNS queries (must be greater than 0)

**Returns:** VARCHAR - A success or error message

**Default:** 4096 cached queries

**Examples:**
```sql
-- Set cache size to 8192 for larger workloads
SELECT set_dns_cache_size(8192);
-- Returns: DNS cache size updated to 8192

-- Set cache size to 2048 for smaller memory footprint
SELECT set_dns_cache_size(2048);
-- Returns: DNS cache size updated to 2048

-- All subsequent DNS lookups use the new cache size
SELECT dns_lookup('example.com');
SELECT reverse_dns_lookup('8.8.8.8');
```

**Note:** Changing the cache size rebuilds the resolver and clears the existing cache. This operation takes effect immediately for all subsequent DNS queries. The cache respects DNS record TTLs and automatically evicts expired entries.

### `corey(hostname)` - Table Function

Queries all TXT records for a hostname and returns them as a table with one row per TXT record. This is useful for advanced filtering, aggregation, and analysis of TXT records.

Finally [Route 53 can be a real database](https://www.lastweekinaws.com/blog/route-53-amazons-premier-database/)!

**Parameters:**
- `hostname` (VARCHAR): The hostname to query for TXT records

**Returns:** A table with a single column:
- `txt_record` (VARCHAR): Each TXT record as a separate row

**Examples:**
```sql
-- Get all TXT records for a domain
SELECT * FROM corey('google.com');

-- Filter TXT records
SELECT * FROM corey('google.com')
WHERE txt_record LIKE '%spf%';

-- Count TXT records
SELECT COUNT(*) as record_count
FROM corey('google.com');

-- Query multiple domains using UNION ALL
SELECT 'google.com' as domain, * FROM corey('google.com')
UNION ALL
SELECT 'github.com' as domain, * FROM corey('github.com')
UNION ALL
SELECT 'cloudflare.com' as domain, * FROM corey('cloudflare.com');

-- Find domains with DMARC records
SELECT '_dmarc.google.com' as domain, * FROM corey('_dmarc.google.com')
WHERE txt_record LIKE 'v=DMARC%'
UNION ALL
SELECT '_dmarc.github.com' as domain, * FROM corey('_dmarc.github.com')
WHERE txt_record LIKE 'v=DMARC%';

-- Alternative: Use dns_lookup_all for dynamic queries with columns
SELECT
    domain,
    dns_lookup_all(domain, 'TXT') as txt_records
FROM (VALUES ('google.com'), ('github.com')) AS domains(domain)
WHERE dns_lookup_all(domain, 'TXT') IS NOT NULL;
```

### Building from Source

#### Prerequisites

- Rust toolchain (1.88 or newer)
- Python 3
- Python 3 venv
- Make
- Git

Installation varies by platform:
- **Linux**: Usually pre-installed or available through package manager
- **macOS**: Install via [Homebrew](https://formulae.brew.sh/)
- **Windows**: Install via [Chocolatey](https://community.chocolatey.org/)

#### Cloning

Clone the repository with submodules:

```shell
git clone --recurse-submodules https://github.com/tobilg/duckdb-dns.git
cd duckdb-dns
```

#### Building

1. Configure the build environment:
```shell
make configure
```

2. Build the extension:
```shell
make debug    # For debug build
make release  # For release build
```

The extension will be output to:
- Debug: `build/debug/extension/dns/dns.duckdb_extension`
- Release: `build/release/extension/dns/dns.duckdb_extension`

### Running the Extension

Start DuckDB with the `-unsigned` flag to load local extensions:

```shell
duckdb -unsigned
```

Load the extension:

```sql
LOAD './build/debug/extension/dns/dns.duckdb_extension';
```

## Usage Examples

### Basic DNS Lookup

```sql
-- Look up IP for a domain
SELECT dns_lookup('github.com') as ip;

-- Look up MX record
SELECT dns_lookup('gmail.com', 'MX') as mx_server;

-- Look up TXT records
SELECT dns_lookup('_dmarc.google.com', 'TXT') as dmarc_policy;

-- Use in WHERE clause
SELECT * FROM users WHERE ip_address = dns_lookup('example.com');
```

### Basic Reverse DNS Lookup

```sql
-- Look up hostname for an IP
SELECT reverse_dns_lookup('1.1.1.1') as hostname;

-- IPv6 addresses work the same way
SELECT reverse_dns_lookup('2606:4700:4700::1111') as hostname;
-- Returns: one.one.one.one

-- Check if hostname matches
SELECT reverse_dns_lookup('8.8.8.8') = 'dns.google' as is_google_dns;

-- Round trip: resolve all IPv6 addresses of a host, then look each one up again
SELECT
    ip,
    reverse_dns_lookup(ip) as hostname
FROM (SELECT unnest(dns_lookup_all('dns.google', 'AAAA')) as ip);
```

### Working with Multiple Record Types

```sql
-- Get all TXT records for a domain
SELECT dns_lookup_all('google.com', 'TXT') as txt_records;

-- Get all MX records sorted by preference
SELECT unnest(dns_lookup_all('gmail.com', 'MX')) as mx_record;

-- Check for SPF records
SELECT
    domain,
    list_contains(dns_lookup_all(domain, 'TXT'), 'v=spf1') as has_spf
FROM (VALUES ('google.com'), ('github.com')) AS domains(domain);
```

### Using the Corey Table Function

```sql
-- Find SPF records for a specific domain
SELECT * FROM corey('google.com')
WHERE txt_record LIKE 'v=spf%';

-- Query multiple domains with UNION ALL
SELECT 'google.com' as domain, * FROM corey('google.com')
WHERE txt_record LIKE 'v=spf%'
UNION ALL
SELECT 'github.com' as domain, * FROM corey('github.com')
WHERE txt_record LIKE 'v=spf%';

-- Count verification records for a domain
SELECT
    COUNT(*) FILTER (WHERE txt_record LIKE '%verification%') as verification_count
FROM corey('google.com');

-- For dynamic queries with column references, use dns_lookup_all instead
SELECT
    domain,
    dns_lookup_all(domain, 'TXT') as txt_records
FROM (VALUES ('google.com'), ('github.com')) AS domains(domain);
```

### Configuring DNS Resolver

```sql
-- Switch to Google Public DNS for faster resolution
SELECT set_dns_config('google');

-- Use Cloudflare DNS for privacy-focused queries
SELECT set_dns_config('cloudflare');

-- All subsequent queries use the new resolver
SELECT dns_lookup('example.com');
SELECT dns_lookup_all('example.com');
SELECT reverse_dns_lookup('1.1.1.1');
```

### Advanced Queries

```sql
-- Look up multiple domains
SELECT
    'google.com' as domain,
    dns_lookup('google.com') as ip
UNION ALL
SELECT
    'cloudflare.com' as domain,
    dns_lookup('cloudflare.com') as ip;

-- Get all IPs for multiple domains
SELECT
    domain,
    dns_lookup_all(domain) as all_ips,
    len(dns_lookup_all(domain)) as ip_count
FROM (VALUES ('google.com'), ('cloudflare.com'), ('github.com')) AS domains(domain);

-- Unnest all IPs from multiple domains
SELECT
    domain,
    unnest(dns_lookup_all(domain)) as ip
FROM (VALUES ('google.com'), ('cloudflare.com')) AS domains(domain);

-- Look up multiple IPs (IPv4 and IPv6 can be mixed) with table
SELECT
    ip,
    reverse_dns_lookup(ip) as hostname
FROM (VALUES
    ('8.8.8.8'),
    ('1.1.1.1'),
    ('208.67.222.222'),
    ('2001:4860:4860::8888')
) AS ips(ip);

-- Filter NULL results (failed lookups)
SELECT
    ip,
    reverse_dns_lookup(ip) as hostname
FROM (VALUES ('8.8.8.8'), ('999.999.999.999')) AS ips(ip)
WHERE reverse_dns_lookup(ip) IS NOT NULL;

-- Use in computed columns
SELECT
    server_name,
    ip_address,
    reverse_dns_lookup(ip_address) as hostname
FROM servers
WHERE dns_lookup(server_name) = ip_address;

-- Check if specific IP is in DNS results
SELECT
    domain,
    list_contains(dns_lookup_all(domain), '142.250.181.206') as has_google_ip
FROM (VALUES ('google.com')) AS domains(domain);
```

## Testing

The extension uses SQLLogicTest format for testing with the DuckDB Python client.

Run tests with:

```shell
make test_debug    # Test debug build
make test_release  # Test release build
```

### Testing with the Matching DuckDB Version

```shell
make clean_all
DUCKDB_TEST_VERSION=2.0.1 make configure
make debug
make test_debug
```

The extension uses DuckDB's experimental v2 C API through `duckdb-neo` and requires the matching DuckDB release (currently `v2.0.1`). DuckDB 1.x is no longer supported. Keep the crates, `api_version` in `src/lib.rs`, `TARGET_DUCKDB_VERSION`, the CI DuckDB version and `DUCKDB_TEST_VERSION` aligned. The test venv in `configure/` is created only once: after upgrading DuckDB, run `make clean_all` before `make configure` to install the matching runtime.

## Development

### Project Structure

- `src/lib.rs`: Main extension code with DNS lookup implementations
- `test/sql/dns.test`: SQLLogicTest test suite
- `Makefile`: Build configuration
- `Cargo.toml`: Rust dependencies and package configuration

### Architecture

The extension implements six scalar functions and one table function:

#### Scalar Functions (using `ScalarCallbacks`):

1. **ReverseDnsLookup**: Reverse DNS lookup (IPv4/IPv6 → hostname)
2. **DnsLookup**: Forward DNS lookup (hostname → first record)
   - Without record_type: Returns first IPv4 address
   - With record_type: Returns first record of specified type
3. **DnsLookupAll**: Forward DNS lookup (hostname → all records as array)
   - Without record_type: Returns all IPv4 addresses
   - With record_type: Returns all records of specified type
4. **SetDnsConfig**: Update DNS resolver configuration
   - Supports presets: default, google, cloudflare, quad9
   - Uses lock-free atomic operations (arc-swap) for instant changes
5. **SetConcurrencyLimit**: Update concurrency limit for DNS requests
   - Controls maximum number of concurrent DNS lookups (default: 50)
   - Uses lock-free atomic operations (arc-swap) for instant changes
   - Prevents TCP connection exhaustion

6. **SetDnsCacheSize**: Update the DNS cache size and clear cached entries

#### Table Function (using `TableFunctionCallbacks`):

7. **Corey**: TXT record query (hostname → table of TXT records)
   - Returns a table with one row per TXT record
   - Useful for filtering and aggregation

All functions:
- Implement vectorized processing for efficiency
- Validate input formats (IPv4 or IPv6 for reverse lookup)
- Use hickory-resolver with global cached instance for consistent resolution
- Support multiple DNS record types: A, AAAA, CNAME, MX, NS, PTR, SOA, SRV, TXT, CAA, CERT 
- Return VARCHAR, VARCHAR[], or table results, or NULL on error
- Process inputs in batches for efficiency
- Handle NULL inputs gracefully

### Configuration

- **Extension Name**: `dns`
- **DuckDB Version**: v2.0.1 (`TARGET_DUCKDB_VERSION` and `DUCKDB_TEST_VERSION` in Makefile)
- **Rust Edition**: 2021 (toolchain 1.88 or newer for `duckdb-neo`)
- **Rust Bindings**: `duckdb-neo` `~0.20001.0` and `duckdb-loadable-macros` `~1.20001.0`
- **Uses Unstable C API**: Yes (`USE_UNSTABLE_C_API=1`); v2 entrypoint with `C_STRUCT_UNSTABLE` metadata
- **Library Type**: cdylib (native dynamic library)

## Known Issues

- Extensions may fail to load on Windows with Python 3.11 (use Python 3.12)
- IPv6 addresses are filtered out in default forward IP lookups (only IPv4 returned; use record type `AAAA` for IPv6)
- `dns_lookup()` without record_type returns only the first IPv4 address found (use `dns_lookup_all()` for all addresses)

## CI/CD

The project uses DuckDB's extension-ci-tools for automated builds across multiple platforms via GitHub Actions.

`.github/workflows/UpdateDuckDB.yml` checks weekly for a new `duckdb-neo` crate release and opens a PR updating its required macro crate, the v2 entrypoint, metadata, test runtime, CI versions, the `extension-ci-tools` submodule and the extension version. CI on PRs opened with the default `GITHUB_TOKEN` waits for manual approval in the Actions tab; add an `UPDATE_PR_TOKEN` secret (PAT with `contents` + `pull-requests` write) to run it automatically.

## License

This project follows the DuckDB extension template structure.

## Contributing

Contributions are welcome! Please ensure all tests pass before submitting pull requests.
