pub fn shared_filter(path: &str) -> Option<&str> {
    let (group, filter) = path.strip_prefix("$share/")?.split_once('/')?;
    (!group.is_empty() && !group.contains(['+', '#', '\0']) && !filter.is_empty()).then_some(filter)
}

pub fn valid_subscription(path: &str) -> bool {
    if path.starts_with("$share/") {
        shared_filter(path).is_some_and(valid_filter)
    } else {
        valid_filter(path)
    }
}

pub fn valid_filter(filter: &str) -> bool {
    if filter.is_empty() || filter.contains('\0') {
        return false;
    }
    let mut levels = filter.split('/').peekable();
    while let Some(level) = levels.next() {
        if level == "#" {
            return levels.peek().is_none();
        }
        if level != "+" && level.contains(['+', '#']) {
            return false;
        }
    }
    true
}

pub fn matches(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && filter.starts_with(['+', '#']) {
        return false;
    }
    let mut levels = topic.split('/');
    for pattern in filter.split('/') {
        if pattern == "#" {
            return true;
        }
        match levels.next() {
            Some(level) if pattern == "+" || pattern == level => {}
            _ => return false,
        }
    }
    levels.next().is_none()
}

// Filters have already passed valid_filter. A trailing # also covers its parent.
pub fn overlap(a: &str, b: &str) -> bool {
    if (a.starts_with('$') && b.starts_with(['+', '#']))
        || (b.starts_with('$') && a.starts_with(['+', '#']))
    {
        return false;
    }
    let (mut left, mut right) = (a.split('/'), b.split('/'));
    loop {
        match (left.next(), right.next()) {
            (Some("#"), _) | (_, Some("#")) | (None, None) => return true,
            (Some(x), Some(y)) if x == y || x == "+" || y == "+" => (),
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_subscription_requires_a_group_and_inner_filter() {
        for path in [
            "$share//jobs",
            "$share/+",
            "$share/+/jobs",
            "$share/g/",
            "$share/g/a/#/b",
        ] {
            assert!(!valid_subscription(path), "{path}");
        }
        assert!(valid_subscription("$share/g//+"));
        assert_eq!(shared_filter("$share/g//+"), Some("/+"));
    }

    #[test]
    fn filters_require_whole_level_wildcards() {
        for filter in ["", "a#", "#/x", "+abc", "x/+x", "a\0"] {
            assert!(!valid_filter(filter), "{filter:?}");
        }
        for filter in ["/", "车辆/+/#", "+", "#", "end/"] {
            assert!(valid_filter(filter), "{filter:?}");
        }
    }

    #[test]
    fn intersecting_filters_include_empty_levels_and_parents() {
        for (a, b, expected) in [
            ("car", "car/#", true),
            ("car/", "car/+", true),
            ("car", "car/+", false),
            ("a/+/c", "a/b/+", true),
            ("a/+/c", "a/+/d", false),
            ("#", "$SYS/#", false),
            ("vehicle/#", "vehicle/$SYS/#", true),
        ] {
            assert_eq!(overlap(a, b), expected);
            assert_eq!(overlap(b, a), expected);
        }
    }

    #[test]
    fn matches_levels_and_system_topics() {
        for (filter, topic, expected) in [
            ("车辆/#", "车辆", true),
            ("车辆/+", "车辆/", true),
            ("车辆/+", "车辆", false),
            ("+", "a/b", false),
            ("#", "$SYS/status", false),
            ("+/status", "$SYS/status", false),
            ("$SYS/#", "$SYS/status", true),
            ("/+", "/", true),
        ] {
            assert_eq!(matches(filter, topic), expected, "{filter} {topic}");
        }
    }
}
