/*
 * shim.c - libguestfs calls with optional arguments, and accessors for the
 * libguestfs structs, so the Rust side never depends on their layout.
 */
#include <stdint.h>
#include <stdlib.h>
#include <guestfs.h>

int
scr_add_drive (guestfs_h *g, const char *filename, const char *format,
               const char *protocol, const char *server, int readonly)
{
  char *servers[2] = { (char *) server, NULL };
  struct guestfs_add_drive_opts_argv o = { .bitmask = 0 };

  o.bitmask |= GUESTFS_ADD_DRIVE_OPTS_READONLY_BITMASK;
  o.readonly = readonly;
  if (format) {
    o.bitmask |= GUESTFS_ADD_DRIVE_OPTS_FORMAT_BITMASK;
    o.format = format;
  }
  if (protocol) {
    o.bitmask |= GUESTFS_ADD_DRIVE_OPTS_PROTOCOL_BITMASK;
    o.protocol = protocol;
  }
  if (server) {
    o.bitmask |= GUESTFS_ADD_DRIVE_OPTS_SERVER_BITMASK;
    o.server = servers;
  }
  return guestfs_add_drive_opts_argv (g, filename, &o);
}

/* compress may be NULL. Keeps numeric owners, xattrs and ACLs. */
int
scr_tar_out (guestfs_h *g, const char *directory, const char *tarfile,
             const char *compress)
{
  struct guestfs_tar_out_opts_argv o = { .bitmask = 0 };

  if (compress) {
    o.bitmask |= GUESTFS_TAR_OUT_OPTS_COMPRESS_BITMASK;
    o.compress = compress;
  }
  o.bitmask |= GUESTFS_TAR_OUT_OPTS_NUMERICOWNER_BITMASK;
  o.numericowner = 1;
  o.bitmask |= GUESTFS_TAR_OUT_OPTS_XATTRS_BITMASK;
  o.xattrs = 1;
  o.bitmask |= GUESTFS_TAR_OUT_OPTS_ACLS_BITMASK;
  o.acls = 1;
  return guestfs_tar_out_opts_argv (g, directory, tarfile, &o);
}

/* Must match struct ScrStat in lib.rs. */
struct scr_stat {
  int64_t ino, mode, nlink, uid, gid, size, blocks;
  int64_t atime_sec, atime_nsec, mtime_sec, mtime_nsec, ctime_sec, ctime_nsec;
};

static void
fill (const struct guestfs_statns *s, struct scr_stat *o)
{
  o->ino = s->st_ino;
  o->mode = s->st_mode;
  o->nlink = s->st_nlink;
  o->uid = s->st_uid;
  o->gid = s->st_gid;
  o->size = s->st_size;
  o->blocks = s->st_blocks;
  o->atime_sec = s->st_atime_sec;
  o->atime_nsec = s->st_atime_nsec;
  o->mtime_sec = s->st_mtime_sec;
  o->mtime_nsec = s->st_mtime_nsec;
  o->ctime_sec = s->st_ctime_sec;
  o->ctime_nsec = s->st_ctime_nsec;
}

void
scr_statns_get (const struct guestfs_statns *s, struct scr_stat *o)
{
  fill (s, o);
}

uint32_t
scr_statns_list_len (const struct guestfs_statns_list *l)
{
  return l->len;
}

void
scr_statns_list_get (const struct guestfs_statns_list *l, uint32_t i,
                     struct scr_stat *o)
{
  fill (&l->val[i], o);
}

uint32_t
scr_dirent_list_len (const struct guestfs_dirent_list *l)
{
  return l->len;
}

int64_t
scr_dirent_ino (const struct guestfs_dirent_list *l, uint32_t i)
{
  return l->val[i].ino;
}

char
scr_dirent_ftyp (const struct guestfs_dirent_list *l, uint32_t i)
{
  return l->val[i].ftyp;
}

const char *
scr_dirent_name (const struct guestfs_dirent_list *l, uint32_t i)
{
  return l->val[i].name;
}
