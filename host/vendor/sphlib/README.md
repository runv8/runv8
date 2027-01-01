# sphlib 3.0

The SHA sources by Thomas Pornin come from
[sphlib commit 15b6b8d8f3e4a43c58ba102d712fa6b8a3317035](https://github.com/pornin/sphlib/tree/15b6b8d8f3e4a43c58ba102d712fa6b8a3317035).
They supply the partial-byte input required by Web Crypto for SHA-1, SHA-256,
SHA-384, and SHA-512. The upstream SHA-2 files also contain the related SHA-224 code.

The C files and headers preserve the upstream code and license notices.
The author's email address was removed from the attribution comments.
Trailing whitespace and mixed indentation were normalized. The upstream
LICENSE is unchanged.

The original files at that commit have these SHA-256 checksums.

```text
1a5b46ad8c1367ce6b5c7b25e7beec6bfc87b0c98b9fdd4a7b9573c6dd1f0a1f  LICENSE
a220b7bb38a43584bf8b27129e1c2361c97ab41a245462e3700a0e1e1f16542d  c/md_helper.c
ea8dcbad449733cacc5d7936d5e11801195cccbc1fc99dcedda6642c9e68802e  c/sha1.c
8968064ae4344cfc9598604765ba21368cb7c9eff7d8a7d0b95cb67bec418feb  c/sha2.c
e7aba24188dfd5244246d7da369c2b54ed0a97f53bb318d9016b0d49bccac556  c/sha2big.c
b77200e9a82f62aa4cd26b5a8228d13b4b454fa13aaa4b6c634e890a1a32872c  c/sph_sha1.h
41362a67c1d9615a4852b71fa2781550e413a288ae30ed28b1e16ec42774900e  c/sph_sha2.h
0a87bd456362fef5f39f1b3541e9e7ecfc0305be2ea89d804fd4e65585b19db9  c/sph_types.h
```
