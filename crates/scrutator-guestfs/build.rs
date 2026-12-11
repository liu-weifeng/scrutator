// 编译 C 垫片（带可选参数的 libguestfs 调用和结构体访问都放在 C 里，按真实头文件编译，
// Rust 一侧不依赖 libguestfs 结构体的内存布局），并链接 libguestfs。
// 需要 libguestfs 的开发包（Debian/Ubuntu：libguestfs-dev，头文件 /usr/include/guestfs.h）。
fn main() {
    println!("cargo:rerun-if-changed=src/shim.c");
    cc::Build::new().file("src/shim.c").warnings(true).compile("scrutator_guestfs_shim");
    println!("cargo:rustc-link-lib=guestfs");
}
