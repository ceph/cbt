# Choosing the data fio writes (`buffer_pattern`)

By default fio fills each write with its own generated data. Set `buffer_pattern` in a
`librbdfio` benchmark to make fio write the contents of a file instead. This is useful when
the data itself affects performance, for example to compare all-zero data with random data, or
data that is zero except for one byte in every 4 KiB block.

`buffer_pattern` is optional. When it is not set, CBT does not pass `--buffer_pattern` to fio,
and the fio command lines are exactly the same as they were before the option existed.

## How it works

fio only treats a `buffer_pattern` value as a file name when it is in single quotes, so fio must
receive:

```
--buffer_pattern='/path/to/pattern.bin'
```

CBT quotes the value with Python's `shlex.quote()`, so that the single quotes survive the shell
that runs fio on the client. In the fio command line that CBT builds this looks like:

```
--buffer_pattern=''"'"'/path/to/pattern.bin'"'"''
```

Give the plain path in the test plan, without quotes. Spaces, `"` and `$` in the path are fine,
but the path cannot contain a single quote (`'`): fio's parser ends the file name at the next
single quote.

* The pattern file must already exist, at the same path, on every client. CBT does not create
  or copy it. Use a full path.
* It applies to the main test runs: every workload in a `workloads` section, or the single run
  when there is no `workloads` section.
* It is never used for prefill.
* fio only uses the pattern for writes, so read workloads are unaffected.

## Setting it per workload

A `buffer_pattern` in the benchmark section applies to every workload. A single workload can:

* use a different file, by setting `buffer_pattern` to that file in the workload
* write fio's default data instead, by setting `buffer_pattern: ''` in the workload

Use `''` to turn it off for a workload, not `~` or an empty value. As described in
[Workloads](Workloads.md#options-written-with-no-value), an option with no value counts as not
set, so the workload would still use the benchmark's `buffer_pattern`.

## Example

Write zeros with a non-zero last byte in every 4 KiB block for most workloads, fio's default
data for the precondition workload, and random data from a file for 1 MiB writes:

```yaml
benchmarks:
  librbdfio:
    cmd_path: '/usr/bin/fio'
    poolname: 'rbd_replicated'
    rbdname: 'cbt-librbdfio'
    use_existing_volumes: True
    volumes_per_client: [2]
    time: 60
    ramp: 20
    time_based: True
    norandommap: True
    fio_out_format: 'json'
    buffer_pattern: '/home/user/patterns/zeros_4k_tailff_64k.bin'
    workloads:
      precondition:
        mode: 'randwrite'
        op_size: 65536
        numjobs: [ 1 ]
        total_iodepth: [ 2 ]
        buffer_pattern: ''
      4krandomwrite:
        mode: 'randwrite'
        op_size: 4096
        numjobs: [ 1 ]
        total_iodepth: [ 2 ]
      1Mrandomwrite:
        mode: 'randwrite'
        op_size: 1048576
        numjobs: [ 1 ]
        total_iodepth: [ 2 ]
        buffer_pattern: '/home/user/patterns/random_64k.bin'
```

Expected result, shortened to the relevant options (volume 0 shown; the command for volume 1 is
the same apart from `--rbdname` and the output file):

`precondition` has no `--buffer_pattern`:

```
sudo /usr/bin/fio --ioengine=rbd ... --rw=randwrite --output-format=json --bs=65536
     --end_fsync=0 --runtime=60 --ramp_time=20 --time_based --norandommap ...
```

`4krandomwrite` uses the benchmark's file:

```
sudo /usr/bin/fio --ioengine=rbd ... --rw=randwrite --output-format=json --bs=4096
     --end_fsync=0 --runtime=60 --ramp_time=20
     --buffer_pattern=''"'"'/home/user/patterns/zeros_4k_tailff_64k.bin'"'"'' --time_based ...
```

`1Mrandomwrite` uses its own file:

```
sudo /usr/bin/fio --ioengine=rbd ... --rw=randwrite --output-format=json --bs=1048576
     --end_fsync=0 --runtime=60 --ramp_time=20
     --buffer_pattern=''"'"'/home/user/patterns/random_64k.bin'"'"'' --time_based ...
```

fio's JSON output for each volume (`json_output.<n>` in the results) records the file under
`global options`, so you can confirm afterwards which data a run wrote:

```
"buffer_pattern" : "'/home/user/patterns/zeros_4k_tailff_64k.bin'"
```

If the file does not exist on a client, fio stops before doing any I/O with
`fio: failed parsing buffer_pattern='<path>'`, so a wrong path does not silently write other data.

## Pattern file size and I/O size

fio fills every write from the start of the pattern file, whatever the I/O size:

* If the I/O is smaller than the file, only the first `bs` bytes of the file are used. For
  example, a 64 KiB file used with 4 KiB writes writes its first 4 KiB every time.
* If the I/O is larger than the file, the file is repeated end to end to fill it, and the last
  copy is cut short.

So:

* If the content of each 4 KiB block matters, make the file size a multiple of 4 KiB, so that
  each repeat starts on a 4 KiB boundary.
* If the important data is near the end of the file, keep `bs` at least as large as the file,
  or that data is never written.
* A 64 KiB file whose 4 KiB blocks are all the same puts the same data in every 4 KiB block for
  any I/O size that is a multiple of 4 KiB, so one file covers 4 KiB to 4 MiB writes.

Note: for every individual write, fio always starts from byte 0 of the pattern file. You cannot
change the offset into the `buffer_pattern` file; this is a limitation of fio. It makes
`buffer_pattern` less useful for compression testing, because the same data is always written:
a long file of realistic data is not worked through from one write to the next.

## Creating pattern files

```bash
# 64 KiB of zeros
head -c 65536 /dev/zero > zeros_64k.bin

# 64 KiB of random data
head -c 65536 /dev/urandom > random_64k.bin

# 64 KiB in which each 4 KiB block is zeros except for a last byte of 0xFF
for i in $(seq 16); do head -c 4095 /dev/zero; printf '\377'; done > zeros_4k_tailff_64k.bin
```

Copy the files to the same path on every client.
