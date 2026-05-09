# snowflakekit

`snowflakekit` 是一个轻量级雪花 ID 生成模块，用于在 Go 服务里生成趋势递增的 `int64` 分布式 ID。

## 安装

```bash
go get github.com/CrazyLionCat/snowflakekit
```

## 快速使用

```go
package main

import (
	"fmt"

	"github.com/CrazyLionCat/snowflakekit"
)

func main() {
	id := snowflakekit.Next()
	fmt.Println(id)
}
```

默认配置会自动根据网卡、主机名和进程号推导 `datacenterID` 与 `workerID`。

## 手动初始化

```go
err := snowflakekit.InitWithConfig(snowflakekit.Config{
	AutoNode:      false,
	Node:          1,
	DatacenterID:  1,
	EpochMS:       snowflakekit.DefaultEpochMS,
	MaxBackwardMS: snowflakekit.DefaultMaxBackwardMS,
})
if err != nil {
	panic(err)
}

id := snowflakekit.Next()
```

## 独立生成器

```go
gen, err := snowflakekit.NewGenerator(snowflakekit.Config{
	AutoNode:     false,
	Node:         3,
	DatacenterID: 7,
})
if err != nil {
	panic(err)
}

id, err := gen.Next()
if err != nil {
	panic(err)
}
```

## 配置说明

| 字段 | 说明 |
| --- | --- |
| `AutoNode` | 是否自动推导节点信息 |
| `Node` | worker id，范围 `0-31` |
| `DatacenterID` | datacenter id，范围 `0-31` |
| `EpochMS` | 起始时间戳，毫秒 |
| `MaxBackwardMS` | 允许短暂等待的最大时钟回拨毫秒数 |

如果发生小幅时钟回拨，生成器会短暂等待；如果等待后仍未恢复，会沿用上一次时间戳继续递增，避免 ID 倒退。
