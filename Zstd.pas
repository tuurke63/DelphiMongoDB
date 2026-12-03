unit Zstd;

interface

uses
  Winapi.Windows, System.Classes, System.Sysutils;

const
  DefMongoDBWireProtocolCompression = 3; //factor used by MongoDB's wire protocol.
  DefMongoDBStorageCompression = 6; // For storage (Wired Tiger) MongoDB uses factor 6.

  MinZSTDCompression = 1;
  DefZSTDCompression = 3;
  MaxZSTDCompression = 22;

{$IFDEF CPUX64}
  ZSTD_LIB = 'libzstd64.dll';
{$ELSE}
  ZSTD_LIB = 'libzstd32.dll';
{$ENDIF}

type
  size_t = NativeInt;

function Zstd_Implemented: Boolean;
function ZStd_isError(Value: size_t): Boolean;
function ZStd_Max_Compressed_length(UncompressedLen: size_t): size_t;
function ZStd_Compress(InData: Pointer; UncompressedLen: size_t; var OutData: TBytes; CompressionLevel: Integer = DefZSTDCompression):
  Boolean;
function ZStd_Uncompress(InData: Pointer; CompressedLen: size_t; var OutData: TBytes; ExpectedLen: size_t): Boolean;

implementation

type
  tZSTD_compress = function(dst: Pointer; dstCapacity: size_t; const src: Pointer; srcSize: size_t; CompressionLevel: Integer): size_t;
    cdecl;
  tZSTD_decompress = function(dst: Pointer; dstCapacity: size_t; const src: Pointer; srcSize: size_t): size_t; cdecl;
  tZSTD_isError = function(returnedSize: size_t): LongBool; cdecl;
  tZSTD_compressBound = function(srcSize: size_t): size_t; cdecl;

var
  fZSTD_compress: tZSTD_compress = nil;
  fZSTD_decompress: tZSTD_decompress = nil;
  fZSTD_isError: tZSTD_isError = nil;
  fZSTD_compressBound: tZSTD_compressBound = nil;

  fInitialized: Boolean = False; //True=unit initialization was completed
  fOkay: Boolean = False; //True=DLL was loaded successfully and all functions were found
  fhDll: tHandle = 0; // handle to libzstd64.dll
  fLock: tObject; // to make initialization threadsafe

function Zstd_Implemented: Boolean;
begin
  if not fInitialized then
  begin
    tMonitor.enter(fLock);
    if not fInitialized then
    begin
      fhDll := LoadLibrary(ZSTD_LIB);
      if fhDll <> 0 then
      begin
        fZSTD_compress := GetProcAddress(fhDll, 'ZSTD_compress');
        fZSTD_decompress := GetProcAddress(fhDll, 'ZSTD_decompress');
        fZSTD_isError := GetProcAddress(fhDll, 'ZSTD_isError');
        fZSTD_compressBound := GetProcAddress(fhDll, 'ZSTD_compressBound');
        fOkay := Assigned(fZSTD_compress) and 
                 Assigned(fZSTD_decompress) and 
                 Assigned(fZSTD_isError) and 
                 Assigned(fZSTD_compressBound);
      end;
      fInitialized := true;
    end;
    tMonitor.exit(fLock);
  end;
  result := fOkay;
end;

function ZStd_isError(Value: size_t): Boolean;
begin
  if Zstd_Implemented then
    result := Boolean(fZSTD_isError(Value))
  else
    result := true;
end;

function ZStd_Max_Compressed_length(UncompressedLen: size_t): size_t;
begin
  if Zstd_Implemented then
    result := fZSTD_compressBound(UncompressedLen)
  else
    result := UncompressedLen;
end;

function ZStd_Compress(InData: Pointer; UncompressedLen: size_t; var OutData: TBytes; CompressionLevel: Integer = DefZSTDCompression):
  Boolean;
var
  MaxLen,
    CompressedLen: size_t;
begin
  result := Zstd_Implemented;
  if result then
  begin
    MaxLen := fZSTD_compressBound(UncompressedLen);
    SetLength(OutData, MaxLen);
    CompressedLen := fZSTD_compress(@OutData[0], MaxLen, InData, UncompressedLen, CompressionLevel);
    if not fZSTD_isError(CompressedLen) then
      SetLength(OutData, CompressedLen) //resize
    else
    begin
      SetLength(OutData, 0);
      result := False;
    end;
  end;
end;

function ZStd_Uncompress(InData: Pointer; CompressedLen: size_t; var OutData: TBytes; ExpectedLen: size_t): Boolean;
var
  ExpandedLen: size_t;
begin
  result := Zstd_Implemented;
  if result then
  begin
    SetLength(OutData, ExpectedLen);
    ExpandedLen := fZSTD_decompress(@OutData[0], ExpectedLen, InData, CompressedLen);
    if not fZSTD_isError(ExpandedLen)  then
      SetLength(OutData, ExpandedLen)
    else
    begin
      SetLength(OutData, 0);
      result := False;
    end;
  end
  else SetLength(OutData, 0);
end;

initialization
  fLock := tObject.create;

finalization
  fLock.free;
end.

