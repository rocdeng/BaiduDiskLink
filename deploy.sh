docker-compose pull
docker-compose up -d --force-recreate --remove-orphans

# 重建 baidudisklink 会让宿主机的 FUSE 挂载换新实例；Emby 容器里的 /BDTV、/BDVideo
# 绑定的是旧实例，不重启会报 ENOTCONN（Transport endpoint is not connected）。
# 等新挂载可用后再重启 Emby，让它重新挂载。
mount_path=$(sed -n 's/^BAIDUDISKLINK_HOST_MOUNT_PATH=//p' .env 2>/dev/null | tail -n 1)
mount_path=${mount_path:-./mnt}
i=0
while [ "$i" -lt 30 ]; do
  ls "$mount_path" >/dev/null 2>&1 && break
  sleep 1
  i=$((i + 1))
done
if docker ps -a --format '{{.Names}}' | grep -qx embyrelease; then
  docker restart embyrelease >/dev/null
fi
