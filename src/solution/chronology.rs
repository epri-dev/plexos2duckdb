//! Periods, phases, and timeslices, plus the timestamps for each phase and period type.

use color_eyre::{Result, eyre::eyre};
use roxmltree::Node;

use super::{SolutionDataset, xml::get_child};

#[derive(Debug, Clone)]
pub(super) struct Period0 {
    interval_id: i64,
    datetime: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct Period1 {
    day_id: i64,
    date: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct Period2 {
    week_id: i64,
    week_ending: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct Period3 {
    month_id: i64,
    month_beginning: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct Period4 {
    fiscal_year_id: i64,
    year_ending: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct Period6 {
    hour_id: i64,
    datetime: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub(super) struct Period7 {
    quarter_id: i64,
    quarter_beginning: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone)]
pub(super) enum PeriodType {
    Interval(Period0),
    Day(Period1),
    Week(Period2),
    Month(Period3),
    Year(Period4),
    Hour(Period6),
    Quarter(Period7),
}

impl PeriodType {
    fn name(&self) -> String {
        match self {
            PeriodType::Interval(_) => "Interval".to_string(),
            PeriodType::Day(_) => "Day".to_string(),
            PeriodType::Week(_) => "Week".to_string(),
            PeriodType::Month(_) => "Month".to_string(),
            PeriodType::Year(_) => "Year".to_string(),
            PeriodType::Hour(_) => "Hour".to_string(),
            PeriodType::Quarter(_) => "Quarter".to_string(),
        }
    }

    fn datetime(&self) -> chrono::DateTime<chrono::Utc> {
        match self {
            PeriodType::Interval(p) => p.datetime,
            PeriodType::Day(p) => p.date,
            PeriodType::Week(p) => p.week_ending,
            PeriodType::Month(p) => p.month_beginning,
            PeriodType::Year(p) => p.year_ending,
            PeriodType::Hour(p) => p.datetime,
            PeriodType::Quarter(p) => p.quarter_beginning,
        }
    }
}

// Discriminants are PLEXOS phase IDs, which also number the t_phase_N tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Phase {
    LT = 1,
    PASA = 2,
    MT = 3,
    ST = 4,
}

impl Phase {
    pub(super) fn from_id(phase_id: i64) -> Result<Self> {
        match phase_id {
            1 => Ok(Self::LT),
            2 => Ok(Self::PASA),
            3 => Ok(Self::MT),
            4 => Ok(Self::ST),
            _ => Err(eyre!(
                "Unknown phase_id {phase_id}; expected 1 (LT), 2 (PASA), 3 (MT), or 4 (ST)"
            )),
        }
    }

    pub(crate) fn id(self) -> i64 {
        self as i64
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::LT => "LT",
            Self::PASA => "PASA",
            Self::MT => "MT",
            Self::ST => "ST",
        }
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Timeslice {
    pub(crate) timeslice_id: i64,
    pub(crate) name: String,
}

impl SolutionDataset {
    pub(super) fn initialize_xml_record_maps(&mut self) {
        for name in [
            "interval", "day", "week", "month", "year", "hour", "quarter",
        ] {
            self.period.entry(name.to_string()).or_default();
        }
    }

    pub(super) fn parse_period0(&mut self, period_node: &Node) -> Result<()> {
        let interval_id = get_child(period_node, "interval_id")?;
        // Required by the schema; validated but not exported.
        for field in ["hour_id", "day_id", "week_id", "month_id", "fiscal_year_id"] {
            get_child::<i64>(period_node, field)?;
        }
        let datetime = get_period_datetime(period_node, "datetime")?;
        get_child::<i64>(period_node, "period_of_day")?;

        let period = Period0 {
            interval_id,
            datetime,
        };
        self.period
            .get_mut("interval")
            .expect("interval records initialized")
            .insert(period.interval_id, PeriodType::Interval(period));
        Ok(())
    }

    pub(super) fn parse_period1(&mut self, period_node: &Node) -> Result<()> {
        let day_id = get_child(period_node, "day_id")?;
        let date = get_period_datetime(period_node, "date")?;
        // Required by the schema; validated but not exported.
        for field in ["week_id", "month_id", "fiscal_year_id"] {
            get_child::<i64>(period_node, field)?;
        }
        let period = Period1 { day_id, date };

        self.period
            .get_mut("day")
            .expect("day records initialized")
            .insert(period.day_id, PeriodType::Day(period));
        Ok(())
    }

    pub(super) fn parse_period2(&mut self, period_node: &Node) -> Result<()> {
        let week_id = get_child(period_node, "week_id")?;
        let week_ending = get_period_datetime(period_node, "week_ending")?;
        let period = Period2 {
            week_id,
            week_ending,
        };
        self.period
            .get_mut("week")
            .expect("week records initialized")
            .insert(period.week_id, PeriodType::Week(period));
        Ok(())
    }

    pub(super) fn parse_period3(&mut self, period_node: &Node) -> Result<()> {
        let month_id = get_child(period_node, "month_id")?;
        let month_beginning = get_period_datetime(period_node, "month_beginning")?;
        let period = Period3 {
            month_id,
            month_beginning,
        };
        self.period
            .get_mut("month")
            .expect("month records initialized")
            .insert(period.month_id, PeriodType::Month(period));
        Ok(())
    }

    pub(super) fn parse_period4(&mut self, period_node: &Node) -> Result<()> {
        let fiscal_year_id = get_child(period_node, "fiscal_year_id")?;
        let year_ending = get_period_datetime(period_node, "year_ending")?;
        let period = Period4 {
            fiscal_year_id,
            year_ending,
        };
        self.period
            .get_mut("year")
            .expect("year records initialized")
            .insert(period.fiscal_year_id, PeriodType::Year(period));
        Ok(())
    }

    pub(super) fn parse_period6(&mut self, period_node: &Node) -> Result<()> {
        let hour_id = get_child(period_node, "hour_id")?;
        let datetime = get_period_datetime(period_node, "datetime")?;
        let period = Period6 { hour_id, datetime };
        self.period
            .get_mut("hour")
            .expect("hour records initialized")
            .insert(period.hour_id, PeriodType::Hour(period));
        Ok(())
    }

    pub(super) fn parse_period7(&mut self, period_node: &Node) -> Result<()> {
        let quarter_id = get_child(period_node, "quarter_id")?;
        let quarter_beginning = get_period_datetime(period_node, "quarter_beginning")?;
        let period = Period7 {
            quarter_id,
            quarter_beginning,
        };
        self.period
            .get_mut("quarter")
            .expect("quarter records initialized")
            .insert(period.quarter_id, PeriodType::Quarter(period));
        Ok(())
    }

    pub(super) fn parse_phase(&mut self, phase: Phase, phase_node: &Node) -> Result<()> {
        let interval_id = get_child(phase_node, "interval_id")?;
        let period_id = get_child(phase_node, "period_id")?;
        self.phase
            .entry(phase)
            .or_default()
            .insert(interval_id, period_id);
        Ok(())
    }

    pub(super) fn parse_timeslice(&mut self, timeslice_node: &Node) -> Result<()> {
        let timeslice_id = get_child(timeslice_node, "timeslice_id")?;
        let name = get_child(timeslice_node, "name")?;

        let timeslice = Timeslice { timeslice_id, name };
        self.timeslice.insert(timeslice.timeslice_id, timeslice);
        Ok(())
    }

    pub(super) fn update_timestamp_block(&mut self) -> Result<()> {
        // Non-interval data is indexed by its own period ID (day_id, month_id, ...) in every
        // phase, so these blocks must not depend on which intervals a phase covers.
        let mut period_rows =
            std::collections::BTreeMap::<String, Vec<(i64, chrono::DateTime<chrono::Utc>)>>::new();
        for records in self.period.values() {
            for (&period_id, period) in records {
                if !matches!(period, PeriodType::Interval(_)) {
                    period_rows
                        .entry(period.name())
                        .or_default()
                        .push((period_id, period.datetime()));
                }
            }
        }

        let intervals = self
            .period
            .get("interval")
            .expect("interval records initialized");
        let mut timestamp_block = std::collections::BTreeMap::new();
        for (phase, interval_periods) in &self.phase {
            // Interval data is indexed by phase period, and one period can span many intervals.
            let interval_rows = interval_periods
                .iter()
                .filter_map(|(interval_id, &period_id)| {
                    let interval = intervals.get(interval_id)?;
                    Some((period_id, interval.datetime()))
                })
                .collect::<Vec<_>>();
            if !interval_rows.is_empty() {
                timestamp_block.insert(format!("{}__Interval", phase.name()), interval_rows);
            }
            for (period_name, rows) in &period_rows {
                timestamp_block.insert(format!("{}__{period_name}", phase.name()), rows.clone());
            }
        }
        self.timestamp_block = timestamp_block;
        Ok(())
    }

    pub(crate) fn period_name(&self, period_id: i64) -> &str {
        match period_id {
            0 => "Interval",
            1 => "Day",
            2 => "Week",
            3 => "Month",
            4 => "Year",
            6 => "Hour",
            7 => "Quarter",
            _ => "Unknown",
        }
    }
}

fn get_period_datetime(node: &Node, field: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    let input: String = get_child(node, field)?;
    if let Ok(datetime) = chrono::DateTime::parse_from_rfc3339(&input) {
        return Ok(datetime.with_timezone(&chrono::Utc));
    }

    // PLEXOS also writes day-first timestamps without offsets. Keep the existing UTC convention
    // for both offset-free formats without guessing a locale or using the machine's time zone.
    let datetime = chrono::NaiveDateTime::parse_from_str(&input, "%Y-%m-%dT%H:%M:%S")
        .or_else(|_| chrono::NaiveDateTime::parse_from_str(&input, "%d/%m/%Y %H:%M:%S"))
        .map_err(|_| {
            eyre!(
                "Invalid PLEXOS datetime in {}.{field}: {input:?}",
                node.tag_name().name()
            )
        })?;
    Ok(datetime.and_utc())
}
