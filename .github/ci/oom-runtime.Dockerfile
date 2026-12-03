FROM docker.io/rockylinux/rockylinux:10
RUN dnf -y install epel-release && \
    dnf -y --enablerepo=crb install cmake elfutils-libelf pmix shadow-utils-subid python3 util-linux && \
    dnf clean all
