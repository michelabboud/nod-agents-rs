; NSIS installer for the unsigned Windows dev bundle (desktop D9
; pipeline half). Build with: makensis -DBUNDLE_DIR=<staged dir> nod.nsi
; The staged dir mirrors stage-linux-bundle.sh output (binaries at
; its root, postgres\bin, dist\web beside them).
;
; Signing is NOT done here: signtool signing of the binaries and
; this installer is CLASSIFY-SEAM-EXTERNAL on owner certificates
; (plan D9). An unsigned installer built by this script is a dev
; bundle only. Staged install/rollback for auto-update lands
; with D8 after D9's first signed release.
Unicode True
!include "MUI2.nsh"

!ifndef BUNDLE_DIR
  !define BUNDLE_DIR "bundle"
!endif

Name "Nod"
OutFile "nod-setup.exe"
InstallDir "$PROGRAMFILES64\Nod"
RequestExecutionLevel admin

!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

Section "Nod"
  SetOutPath "$INSTDIR"
  File "${BUNDLE_DIR}\nod-desktop.exe"
  File "${BUNDLE_DIR}\nod-server.exe"
  SetOutPath "$INSTDIR\postgres\bin"
  File "${BUNDLE_DIR}\postgres\bin\initdb.exe"
  File "${BUNDLE_DIR}\postgres\bin\postgres.exe"
  File "${BUNDLE_DIR}\postgres\bin\psql.exe"
  SetOutPath "$INSTDIR\dist\web"
  File /r "${BUNDLE_DIR}\dist\web\*.*"
  SetOutPath "$INSTDIR"

  CreateShortcut "$DESKTOP\Nod.lnk" "$INSTDIR\nod-desktop.exe"
  CreateDirectory "$SMPROGRAMS\Nod"
  CreateShortcut "$SMPROGRAMS\Nod\Nod.lnk" "$INSTDIR\nod-desktop.exe"
  CreateShortcut "$SMPROGRAMS\Nod\Uninstall Nod.lnk" "$INSTDIR\uninstall.exe"

  ; nod:// protocol registration (packaged builds only, D15/D9).
  WriteRegStr HKCR "nod" "URL Protocol" ""
  WriteRegStr HKCR "nod" "" "URL:Nod Protocol"
  WriteRegStr HKCR "nod\shell\open\command" "" '"$INSTDIR\nod-desktop.exe" "%1"'

  WriteUninstaller "$INSTDIR\uninstall.exe"
  WriteRegStr HKLM "Software\Microsoft\Windows\CurrentVersion\Uninstall\Nod" \
    "DisplayName" "Nod"
  WriteRegStr HKLM "Software\Microsoft\Windows\CurrentVersion\Uninstall\Nod" \
    "UninstallString" '"$INSTDIR\uninstall.exe"'
SectionEnd

Section "Uninstall"
  DeleteRegKey HKCR "nod"
  DeleteRegKey HKLM "Software\Microsoft\Windows\CurrentVersion\Uninstall\Nod"
  Delete "$DESKTOP\Nod.lnk"
  RMDir /r "$SMPROGRAMS\Nod"
  RMDir /r "$INSTDIR"
SectionEnd
