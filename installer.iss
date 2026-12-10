[Setup]
AppName=LiveTranslate
AppVersion=1.0
AppPublisher=Jaydenso
DefaultDirName={autopf}\LiveTranslate
DefaultGroupName=LiveTranslate
OutputDir=.
OutputBaseFilename=LiveTranslate-Setup
Compression=lzma2
SolidCompression=yes
SetupIconFile=app.ico
UninstallDisplayIcon={app}\LiveTranslate.exe
PrivilegesRequired=lowest

[Languages]
Name: "chinesetraditional"; MessagesFile: "compiler:Languages\ChineseTraditional.isl"

[Tasks]
Name: "desktopicon"; Description: "喺桌面整捷徑"; GroupDescription: "額外捷徑："

[Files]
Source: "pkg\LiveTranslate.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "pkg\yt-dlp.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "pkg\ffmpeg.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "pkg\使用說明.txt"; DestDir: "{app}"; Flags: ignoreversion

[Icons]
Name: "{group}\LiveTranslate"; Filename: "{app}\LiveTranslate.exe"
Name: "{autodesktop}\LiveTranslate"; Filename: "{app}\LiveTranslate.exe"; Tasks: desktopicon

[Run]
Filename: "{app}\LiveTranslate.exe"; Description: "即刻開 LiveTranslate"; Flags: nowait postinstall skipifsilent
