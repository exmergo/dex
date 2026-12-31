**`maintain verify` says when a cumulative metric's limit is held to the period's first day.** MetricFlow reports a cumulative metric for a week, month, quarter or year by its `period_agg`, which is `first` unless the metric says otherwise, so a limit on a month-to-date total was judged on one day of data and nothing said so.

The verdict is unchanged, because the layer's definition decides the value. The metric's record under `data.metric_limits` now carries `period_agg`, and `value_day` where it is `first`, and a warning names the metric and the day. A derived or ratio metric that reads a cumulative input is warned about too, with the input named. Set `period_agg: last` on the cumulative metric to have the limit judged on the period's closing value.

`explore semantic list` also shows a cumulative metric's `period_agg` under `vendor_params` where the compiled project states one.
