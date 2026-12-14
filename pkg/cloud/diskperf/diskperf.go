// Package diskperf prices the provisioned IOPS and throughput that cloud
// providers bill per disk, on top of per-GiB capacity.
package diskperf

// Performance is the provisioned IOPS and throughput of a single disk.
// Throughput is held in MiBps, the unit both GCE and EBS storage classes
// express it in, regardless of the unit a provider's catalog prices it in.
type Performance struct {
	IOPS            float64
	ThroughputMiBps float64
}

// IsZero reports whether a disk provisions no performance at all.
func (p Performance) IsZero() bool {
	return p.IOPS == 0 && p.ThroughputMiBps == 0
}

// ThroughputGiBps converts to the unit AWS catalogues provisioned throughput
// in. Its EBS SKU is described as "$0.04 per provisioned MiBps-month" but
// publishes 40.96 per GiBps-mo as the machine readable price, so pricing MiBps
// against it overstates the charge 1024-fold.
func (p Performance) ThroughputGiBps() float64 {
	return p.ThroughputMiBps / 1024
}

// Billable subtracts the baseline a disk type includes at no extra charge.
// Providers publish the baseline in documentation rather than in their pricing
// APIs, so callers supply it; a zero baseline bills from the first unit.
func (p Performance) Billable(baseline Performance) Performance {
	return Performance{
		IOPS:            max(0, p.IOPS-baseline.IOPS),
		ThroughputMiBps: max(0, p.ThroughputMiBps-baseline.ThroughputMiBps),
	}
}

// AmortizedHourlyRate folds a disk's flat hourly performance charge into its
// per-GiB-hour capacity rate.
//
// models.PV carries a single per-GiB-hour rate and downstream cost is
// rate x GiB x hours, so a flat per-disk charge has to be spread over the
// disk's capacity for that product to come out at the disk's true hourly cost.
func AmortizedHourlyRate(capacityRate, performanceHourlyCost, sizeGiB float64) float64 {
	if sizeGiB <= 0 {
		return capacityRate
	}
	return capacityRate + performanceHourlyCost/sizeGiB
}
