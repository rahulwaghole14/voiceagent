def list_devices():
    import pyaudio

    audio = pyaudio.PyAudio()
    result = {"inputs": [], "outputs": []}
    try:
        for index in range(audio.get_device_count()):
            try:
                info = audio.get_device_info_by_index(index)
                host = audio.get_host_api_info_by_index(info["hostApi"])["name"]
            except OSError:
                continue
            for key, channels in (("inputs", "maxInputChannels"), ("outputs", "maxOutputChannels")):
                if info[channels]:
                    result[key].append(dict(index=index, name=info["name"], host=host,
                                            sample_rate=int(info["defaultSampleRate"])))
        return result
    finally:
        audio.terminate()
