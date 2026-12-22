// Saved results of the sample queries, shown before the engine has loaded.
const RECORDED = [
 {
  "name": "Average price by stock",
  "sql": "SELECT sym, sum(qty) AS shares,\n       round(sum(px * qty) / sum(qty), 2) AS avg_price\nFROM trades\nGROUP BY sym\nORDER BY shares DESC",
  "result": {
   "header": [
    "sym",
    "shares",
    "avg_price"
   ],
   "rows": [
    [
     "NVDA",
     415453,
     573.38
    ],
    [
     "AMZN",
     407268,
     86.71
    ],
    [
     "AAPL",
     404231,
     305.86
    ],
    [
     "MSFT",
     400897,
     153.1
    ],
    [
     "META",
     393607,
     344.63
    ],
    [
     "GOOG",
     393375,
     473.4
    ],
    [
     "TSLA",
     389954,
     70.16
    ],
    [
     "JPM",
     386854,
     450.7
    ]
   ],
   "total": 8,
   "cols": [
    "sym",
    "px",
    "qty"
   ],
   "files": [
    "trades-merged.parquet"
   ],
   "scanned": 36000,
   "bytesRead": 156205,
   "bytesTotal": 449460,
   "ms": 28.199999999953434
  }
 },
 {
  "name": "Biggest trades",
  "sql": "SELECT ts, sym, side, qty, px\nFROM trades\nORDER BY qty DESC\nLIMIT 8",
  "result": {
   "header": [
    "ts",
    "sym",
    "side",
    "qty",
    "px"
   ],
   "rows": [
    [
     "2026-12-14 17:00:05.146",
     "JPM",
     "sell",
     "3134",
     448.78
    ],
    [
     "2026-12-14 20:02:13.912",
     "MSFT",
     "buy",
     "2638",
     146.72
    ],
    [
     "2026-12-14 15:37:19.245",
     "MSFT",
     "sell",
     "2628",
     151.58
    ],
    [
     "2026-12-14 15:26:52.57",
     "JPM",
     "sell",
     "2554",
     456.41
    ],
    [
     "2026-12-14 20:06:25.898",
     "AMZN",
     "buy",
     "2295",
     91.94
    ],
    [
     "2026-12-14 17:55:52.029",
     "AAPL",
     "sell",
     "2064",
     305.97
    ],
    [
     "2026-12-14 20:56:41.674",
     "AMZN",
     "buy",
     "1958",
     87.29
    ],
    [
     "2026-12-14 17:35:15.548",
     "AAPL",
     "buy",
     "1953",
     311.89
    ]
   ],
   "total": 8,
   "cols": [
    "ts",
    "sym",
    "px",
    "qty",
    "side"
   ],
   "files": [
    "trades-merged.parquet"
   ],
   "scanned": 36000,
   "bytesRead": 344970,
   "bytesTotal": 449460,
   "ms": 25.300000000046566
  }
 },
 {
  "name": "Volume by hour",
  "sql": "SELECT date_trunc('hour', ts) AS hour,\n       count(*) AS trades, sum(qty) AS shares\nFROM trades\nGROUP BY hour\nORDER BY hour",
  "result": {
   "header": [
    "hour",
    "trades",
    "shares"
   ],
   "rows": [
    [
     "2026-12-14 14:00:00",
     "2791",
     231877
    ],
    [
     "2026-12-14 15:00:00",
     "5574",
     507136
    ],
    [
     "2026-12-14 16:00:00",
     "5479",
     480591
    ],
    [
     "2026-12-14 17:00:00",
     "5579",
     491387
    ],
    [
     "2026-12-14 18:00:00",
     "5540",
     502143
    ],
    [
     "2026-12-14 19:00:00",
     "5503",
     493558
    ],
    [
     "2026-12-14 20:00:00",
     "5534",
     484947
    ]
   ],
   "total": 7,
   "cols": [
    "ts",
    "qty"
   ],
   "files": [
    "trades-merged.parquet"
   ],
   "scanned": 36000,
   "bytesRead": 227377,
   "bytesTotal": 449460,
   "ms": 14.20000000006985
  }
 },
 {
  "name": "Count every row",
  "sql": "SELECT count(*) AS trades\nFROM trades",
  "result": {
   "header": [
    "trades"
   ],
   "rows": [
    [
     "36000"
    ]
   ],
   "total": 1,
   "cols": [],
   "files": [
    "trades-merged.parquet"
   ],
   "scanned": 36000,
   "bytesRead": 0,
   "bytesTotal": 449460,
   "ms": 1.5
  }
 }
];
