# Example MRT data

The example deliberately does not commit a third-party binary fixture.

Run:

```bash
../fetch-example-data.sh .
```

This downloads the 13 KB `rrc03` update fixture from the official BGPKIT
parser repository and saves it as `updates.20100227.1600.gz`. The standard
MRT filename lets BGPronto derive the five-minute interval boundary. The file
verifies SHA-256 digest
`cca59f359818c3dacc18014e50ce3b656cbc4d86be97cbfbdd6771047a2e71fd`.

`run.sh example` performs the same step automatically in its own work
directory.

