# Live instrument clock calibration

A trusted loopback TCP collector accepts newline-delimited JSON. A capture request `{"op":"capture","device":"probe","tick":100}` advances a registered instrument. It returns integer canonical time and the calibration generation. Two reference anchors install an exact affine mapping through `{"op":"reload","device":"probe","expected":0,"anchors":[[100,100],[120,125]]}`. Rates span 1/2 through 2, and integer times truncate toward zero. A reload is refused if the next possible tick would cross the last confirmed time. Duplicate or non-advancing captures are refused. Devices share no calibration state, and each clock is kept in memory.

Python 3.11 standard library. The synthetic demo captures time 100, refuses a backward correction, and maps tick 108 to time 110 on the original connection.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B clock.py probe reference --port 7700
```
