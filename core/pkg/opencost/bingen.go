package opencost

////////////////////////////////////////////////////////////////////////////////
// NOTE: If you add fields to _any_ struct that is serialized by bingen, please
// make sure to add those fields to the END of the struct definition. This is
// required for backwards-compatibility. So:
//
// type Foo struct {
//     ExistingField1 string
//     ExistingField2 int
// }
//
// becomes:
//
// type Foo struct {
//     ExistingField1 string
//     ExistingField2 int
//     NewField       float64 // @bingen: <- annotation ref: bingen README
// }
//
////////////////////////////////////////////////////////////////////////////////

// Default Version Set (uses -version flag passed) includes shared resources
// @bingen:generate:Window

// Asset Version Set: Includes Asset pipeline specific resources
// @bingen:set[name=Assets,version=21]
// @bingen:generate:Any
// @bingen:generate:Asset
// @bingen:generate:AssetLabels
// @bingen:generate:AssetProperties
// @bingen:generate:AssetProperty
// @bingen:generate[streamable,stringtable,preprocess,postprocess]:AssetSet
// @bingen:generate:AssetSetRange
// @bingen:generate:Breakdown
// @bingen:generate:Cloud
// @bingen:generate:ClusterManagement
// @bingen:generate:Disk
// @bingen:generate:LoadBalancer
// @bingen:generate:Network
// @bingen:generate:Node
// @bingen:generate:NodeOverhead
// @bingen:generate:SharedAsset
// @bingen:end

// Allocation Version Set: Includes Allocation pipeline specific resources
// @bingen:set[name=Allocation,version=25]
// @bingen:generate[migrate]:Allocation
// @bingen:generate[streamable,stringtable]:AllocationSet
// @bingen:generate:AllocationSetRange
// @bingen:generate:AllocationProperties
// @bingen:generate:AllocationProperty
// @bingen:generate:AllocationLabels
// @bingen:generate:AllocationAnnotations
// @bingen:generate:RawAllocationOnlyData
// @bingen:generate:PVAllocations
// @bingen:generate:PVKey
// @bingen:generate:PVAllocation
// @bingen:generate:LbAllocations
// @bingen:generate:LbAllocation
// @bingen:generate:GPUAllocation
// @bingen:end

// @bingen:set[name=CloudCost,version=3]
// @bingen:generate:CloudCost
// @bingen:generate:CostMetric
// @bingen:generate[streamable,stringtable]:CloudCostSet
// @bingen:generate:CloudCostSetRange
// @bingen:generate:CloudCostProperties
// @bingen:generate:CloudCostLabels
// @bingen:end

// NetworkInsight version 2: NetworkDetail.Bytes is stored in bytes; version 1
// stored GiB and is converted on decode by migrateNetworkDetail.
// @bingen:set[name=NetworkInsight,version=2]
// @bingen:generate[streamable,stringtable]:NetworkInsightSet
// @bingen:generate:NetworkInsight
// @bingen:generate:NetworkTrafficDirection
// @bingen:generate:NetworkTrafficType
// @bingen:generate[migrate]:NetworkDetail
// @bingen:generate:NetworkDetailsSet
// @bingen:end

//go:generate bingen -package=opencost -version=18
