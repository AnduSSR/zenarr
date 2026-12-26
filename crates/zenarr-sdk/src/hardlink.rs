//! TrueNAS ZFS Atomic Hardlink & TRaSH-Guides Media Naming Utilities.
//!
//! When `/data/torrents` and `/data/media` reside on the same TrueNAS ZFS dataset,
//! `atomic_hardlink_or_copy` links completed files in <1 ms with zero duplicate disk usage
//! while `zenarr-plugin-qbittorrent` continues seeding uninterrupted.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

#[derive(Debug, Clone)]
pub struct HardlinkOutcome {
    pub destination: PathBuf,
    pub is_hardlink: bool,
    pub inode: u64,
    pub size_bytes: u64,
}

pub fn sanitize_filename(input: &str) -> String {
    input
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '-',
            _ => c,
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn format_movie_destination(
    movies_root: &Path,
    title: &str,
    year: u16,
    quality_badge: &str,
    source_file: &Path,
) -> PathBuf {
    let ext = source_file
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("mkv");
    let clean = sanitize_filename(title);
    let folder = format!("{clean} ({year})");
    let filename = format!("{clean} ({year}) [{quality_badge}].{ext}");
    movies_root.join(folder).join(filename)
}

pub fn format_episode_destination(
    tv_root: &Path,
    series_title: &str,
    year: u16,
    season: u32,
    episode: u32,
    episode_title: &str,
    quality_badge: &str,
    source_file: &Path,
) -> PathBuf {
    let ext = source_file
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("mkv");
    let clean_series = sanitize_filename(series_title);
    let clean_ep = sanitize_filename(episode_title);
    let series_folder = format!("{clean_series} ({year})");
    let season_folder = format!("Season {season:02}");
    let filename = format!(
        "{clean_series} - S{season:02}E{episode:02} - {clean_ep} [{quality_badge}].{ext}"
    );
    tv_root
        .join(series_folder)
        .join(season_folder)
        .join(filename)
}

pub fn atomic_hardlink_or_copy(src: &Path, dst: &Path) -> Result<HardlinkOutcome> {
    let src_meta = std::fs::metadata(src)
        .with_context(|| format!("source media file does not exist: {}", src.display()))?;

    if let Some(parent) = dst.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create media folder {}", parent.display()))?;
    }

    if dst.exists() {
        let _ = std::fs::remove_file(dst);
    }

    let is_hardlink = match std::fs::hard_link(src, dst) {
        Ok(()) => true,
        Err(err) => {
            // EXDEV (18) occurs only if user mounted separate filesystems instead of a single TrueNAS dataset
            tracing::warn!(
                src = %src.display(),
                dst = %dst.display(),
                error = %err,
                "hard_link unavailable (likely cross-device mount), falling back to file copy"
            );
            std::fs::copy(src, dst).with_context(|| {
                format!(
                    "failed to copy {} to {}",
                    src.display(),
                    dst.display()
                )
            })?;
            false
        }
    };

    let dst_meta = std::fs::metadata(dst)?;
    let verified_hardlink = is_hardlink && (src_meta.ino() == dst_meta.ino());

    Ok(HardlinkOutcome {
        destination: dst.to_path_buf(),
        is_hardlink: verified_hardlink,
        inode: dst_meta.ino(),
        size_bytes: dst_meta.len(),
    })
}

pub fn is_video_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "mkv" | "mp4" | "avi" | "m4v" | "ts" | "m2ts" | "webm" | "mov" | "wmv"
            )
        })
        .unwrap_or(false)
}

pub fn is_sample_path(path: &Path) -> bool {
    let lower = path.to_string_lossy().to_ascii_lowercase();
    lower.contains("/sample/")
        || lower.contains("\\sample\\")
        || path
            .file_stem()
            .and_then(|s| s.to_str())
            .map(|s| {
                let sl = s.to_ascii_lowercase();
                sl == "sample" || sl.ends_with("-sample") || sl.ends_with(".sample")
            })
            .unwrap_or(false)
}

pub fn pick_primary_media_file(content_path: &Path) -> Result<PathBuf> {
    if content_path.is_file() {
        return Ok(content_path.to_path_buf());
    }
    // Rank tuple: (is_non_sample_video, is_video, size_bytes)
    let mut best: Option<((bool, bool, u64), PathBuf)> = None;
    if content_path.is_dir() {
        let mut stack = vec![content_path.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir)? {
                let entry = entry?;
                let path = entry.path();
                let meta = entry.metadata()?;
                if meta.is_dir() {
                    stack.push(path);
                } else if meta.is_file() {
                    let video = is_video_path(&path);
                    let non_sample_video = video && !is_sample_path(&path);
                    let rank = (non_sample_video, video, meta.len());
                    if best.as_ref().map(|(b, _)| rank > *b).unwrap_or(true) {
                        best = Some((rank, path));
                    }
                }
            }
        }
    }
    best.map(|(_, p)| p).with_context(|| {
        format!(
            "no completed files found inside torrent content path {}",
            content_path.display()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hardlinks_with_matching_inode_on_same_filesystem() {
        let tmp = std::env::temp_dir().join(format!("zenarr-hl-test-{}", uuid::Uuid::new_v4()));
        let torrents_dir = tmp.join("torrents/movies");
        let media_dir = tmp.join("media/movies");
        std::fs::create_dir_all(&torrents_dir).unwrap();
        let src = torrents_dir.join("Sintel.2010.2160p.REMUX.mkv");
        std::fs::write(&src, vec![42u8; 4096]).unwrap();

        let dst = format_movie_destination(&media_dir, "Sintel", 2010, "Remux-2160p-HEVC", &src);
        let outcome = atomic_hardlink_or_copy(&src, &dst).unwrap();

        assert!(outcome.is_hardlink);
        assert_eq!(outcome.size_bytes, 4096);
        assert_eq!(
            std::fs::metadata(&src).unwrap().ino(),
            outcome.inode
        );
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
