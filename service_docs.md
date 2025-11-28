# Ruby logger service
A systemd service file must be placed in /etc/systemd/system/
in our case, we've symlinked it for easy maintenance and access.

```
### Create the service
sudo ln -sf /home/smiley/Code/logger-rs/rusty-logger.service /etc/systemd/system/rusty-logger.service

### Enable the service
*note: the aforementioned step needs to be done first, because usually disabling will delete the file itself*
sudo systemctl enable rusty-logger.service

### Stop the service
sudo systemctl stop rusty-logger.service

### Check status
sudo systemctl status rusty-logger.service

### Remove the service
sudo rm /etc/systemd/system/rusty-logger.service 
```

**Note: All updates to the service file must be performed to /home/smiley/Code/ruby/ruby_logger.service not the symlink!**
