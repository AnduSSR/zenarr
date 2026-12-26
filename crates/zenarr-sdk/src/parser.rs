//! Release title parser, quality profile registry, and custom-format release scorer.

use std::sync::OnceLock;

use regex::Regex;

use crate::schemas::{
    ParsedReleaseMeta, QualityProfile, ReleaseCandidate, ReleaseSource, Resolution, ScoredRelease,
    VideoCodec,
};

pub fn default_quality_profiles() -> Vec<QualityProfile> {
    vec![
        QualityProfile {
            id: "any".to_string(),
            name: "Any (720p–2160p)".to_string(),
            min_resolution: Resolution::R480p,
            max_resolution: Resolution::R2160p,
            preferred_resolution: Resolution::R1080p,
            prefer_hdr: true,
            prefer_hevc_av1: true,
            reject_cam: true,
        },
        QualityProfile {
            id: "hd-1080p".to_string(),
            name: "HD-1080p Optimal".to_string(),
            min_resolution: Resolution::R720p,
            max_resolution: Resolution::R1080p,
            preferred_resolution: Resolution::R1080p,
            prefer_hdr: false,
            prefer_hevc_av1: true,
            reject_cam: true,
        },
        QualityProfile {
            id: "uhd-2160p".to_string(),
            name: "Ultra-HD 2160p HDR / Remux".to_string(),
            min_resolution: Resolution::R1080p,
            max_resolution: Resolution::R2160p,
            preferred_resolution: Resolution::R2160p,
            prefer_hdr: true,
            prefer_hevc_av1: true,
            reject_cam: true,
        },
    ]
}

pub fn find_profile(id: &str) -> QualityProfile {
    default_quality_profiles()
        .into_iter()
        .find(|p| p.id == id)
        .unwrap_or_else(|| default_quality_profiles().remove(0))
}

pub fn parse_release_title(raw: &str) -> ParsedReleaseMeta {
    static SE_RE: OnceLock<Regex> = OnceLock::new();
    static SP_RE: OnceLock<Regex> = OnceLock::new();
    static YEAR_RE: OnceLock<Regex> = OnceLock::new();
    static GROUP_RE: OnceLock<Regex> = OnceLock::new();

    let se_re = SE_RE.get_or_init(|| Regex::new(r"(?i)\bS(\d{1,2})E(\d{1,3})\b").unwrap());
    let sp_re =
        SP_RE.get_or_init(|| Regex::new(r"(?i)\b(?:S(\d{1,2})|Season[.\s_]+(\d{1,2}))\b").unwrap());
    let year_re = YEAR_RE.get_or_init(|| Regex::new(r"\b(19\d{2}|20\d{2})\b").unwrap());
    let group_re = GROUP_RE.get_or_init(|| Regex::new(r"-([A-Za-z0-9]+)(?:\.[a-z0-9]{2,4})?$").unwrap());

    let upper = raw.to_ascii_uppercase();

    let resolution = if upper.contains("2160P") || upper.contains("4K") || upper.contains("UHD") {
        Resolution::R2160p
    } else if upper.contains("1080P") {
        Resolution::R1080p
    } else if upper.contains("720P") {
        Resolution::R720p
    } else if upper.contains("480P") || upper.contains("SD") {
        Resolution::R480p
    } else {
        Resolution::R1080p
    };

    let source = if upper.contains("REMUX") {
        ReleaseSource::Remux
    } else if upper.contains("BLURAY") || upper.contains("BLU-RAY") || upper.contains("BDRIP") {
        ReleaseSource::BluRay
    } else if upper.contains("WEB-DL") || upper.contains("WEBDL") {
        ReleaseSource::WebDl
    } else if upper.contains("WEBRIP") {
        ReleaseSource::WebRip
    } else if upper.contains("HDTV") {
        ReleaseSource::Hdtv
    } else if upper.contains(".CAM.") || upper.contains("HDCAM") || upper.contains("TELESYNC") {
        ReleaseSource::Cam
    } else {
        ReleaseSource::WebDl
    };

    let codec = if upper.contains("AV1") {
        VideoCodec::Av1
    } else if upper.contains("HEVC")
        || upper.contains("X265")
        || upper.contains("H.265")
        || upper.contains("H265")
    {
        VideoCodec::Hevc
    } else if upper.contains("X264") || upper.contains("H.264") || upper.contains("H264") {
        VideoCodec::H264
    } else {
        VideoCodec::Unknown
    };

    let hdr = if upper.contains("DV") || upper.contains("DOLBY.VISION") || upper.contains("DOVI") {
        Some("DV HDR".to_string())
    } else if upper.contains("HDR10+") || upper.contains("HDR10PLUS") {
        Some("HDR10+".to_string())
    } else if upper.contains("HDR") {
        Some("HDR10".to_string())
    } else {
        None
    };

    let (mut season, mut episode, mut is_season_pack) = (None, None, false);
    if let Some(caps) = se_re.captures(raw) {
        season = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok());
        episode = caps.get(2).and_then(|m| m.as_str().parse::<u32>().ok());
    } else if let Some(caps) = sp_re.captures(raw) {
        season = caps
            .get(1)
            .or_else(|| caps.get(2))
            .and_then(|m| m.as_str().parse::<u32>().ok());
        is_season_pack = season.is_some();
    }

    let year = year_re
        .captures_iter(raw)
        .filter_map(|c| c.get(1)?.as_str().parse::<u16>().ok())
        .find(|&y| y != 2160 && y != 1080);

    let release_group = group_re
        .captures(raw)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_string());

    // Extract clean title up to year or SxxExx or resolution token
    let normalized = raw.replace(['.', '_'], " ");
    let clean_title = normalized
        .split_whitespace()
        .take_while(|tok| {
            let up = tok.to_ascii_uppercase();
            !matches!(
                up.as_str(),
                "2160P" | "1080P" | "720P" | "480P" | "UHD" | "BLURAY" | "WEB-DL" | "WEBRIP"
            ) && !se_re.is_match(tok)
                && tok
                    .parse::<u16>()
                    .map(|n| !(1920..=2099).contains(&n))
                    .unwrap_or(true)
        })
        .collect::<Vec<_>>()
        .join(" ");

    let mut badge_parts = vec![source.label().to_string(), resolution.label().to_string()];
    if codec != VideoCodec::Unknown {
        badge_parts.push(codec.label().to_string());
    }
    if let Some(ref h) = hdr {
        badge_parts.push(h.clone());
    }

    ParsedReleaseMeta {
        clean_title: if clean_title.is_empty() {
            normalized
        } else {
            clean_title
        },
        year,
        resolution,
        source,
        codec,
        hdr,
        season,
        episode,
        is_season_pack,
        release_group,
        quality_badge: badge_parts.join("-"),
    }
}

pub fn score_release(candidate: &ReleaseCandidate, profile: &QualityProfile) -> ScoredRelease {
    let mut rejections = Vec::new();
    let p = &candidate.parsed;

    if profile.reject_cam && p.source == ReleaseSource::Cam {
        rejections.push("CAM/Telesync source rejected by profile".to_string());
    }
    if p.resolution < profile.min_resolution {
        rejections.push(format!(
            "Resolution {} below minimum {}",
            p.resolution.label(),
            profile.min_resolution.label()
        ));
    }
    if p.resolution > profile.max_resolution {
        rejections.push(format!(
            "Resolution {} exceeds maximum {}",
            p.resolution.label(),
            profile.max_resolution.label()
        ));
    }

    let mut score: i32 = match p.resolution {
        Resolution::R2160p => 400,
        Resolution::R1080p => 300,
        Resolution::R720p => 180,
        Resolution::R480p => 80,
        Resolution::Unknown => 50,
    };

    if p.resolution == profile.preferred_resolution {
        score += 150;
    }

    score += match p.source {
        ReleaseSource::Remux => 140,
        ReleaseSource::BluRay => 110,
        ReleaseSource::WebDl => 95,
        ReleaseSource::WebRip => 75,
        ReleaseSource::Hdtv => 50,
        ReleaseSource::Cam => -500,
        ReleaseSource::Unknown => 20,
    };

    if profile.prefer_hevc_av1 && matches!(p.codec, VideoCodec::Av1 | VideoCodec::Hevc) {
        score += 65;
    }
    if profile.prefer_hdr && p.hdr.is_some() {
        score += 55;
    }

    // Seeder health bonus (capped)
    score += (candidate.seeders.min(200) / 4) as i32;

    ScoredRelease {
        candidate: candidate.clone(),
        score,
        approved: rejections.is_empty(),
        rejections,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_uhd_hdr_remux_movie_release() {
        let meta = parse_release_title(
            "Sintel.2010.2160p.UHD.BluRay.REMUX.DV.HDR10.HEVC.Atmos-Blender",
        );
        assert_eq!(meta.clean_title, "Sintel");
        assert_eq!(meta.year, Some(2010));
        assert_eq!(meta.resolution, Resolution::R2160p);
        assert_eq!(meta.source, ReleaseSource::Remux);
        assert_eq!(meta.codec, VideoCodec::Hevc);
        assert_eq!(meta.hdr.as_deref(), Some("DV HDR"));
        assert_eq!(meta.release_group.as_deref(), Some("Blender"));
    }

    #[test]
    fn parses_tv_episode_release() {
        let meta = parse_release_title("Cosmos.Laundromat.S01E01.1080p.WEB-DL.AV1-OpenMedia");
        assert_eq!(meta.clean_title, "Cosmos Laundromat");
        assert_eq!(meta.season, Some(1));
        assert_eq!(meta.episode, Some(1));
        assert_eq!(meta.resolution, Resolution::R1080p);
        assert_eq!(meta.source, ReleaseSource::WebDl);
        assert_eq!(meta.codec, VideoCodec::Av1);
    }
}
