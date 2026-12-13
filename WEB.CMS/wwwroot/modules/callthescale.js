$(document).ready(function () {
    _Call_The_Scale.init();
   
    // Ấn loa → recheck biển↔audio → phát → hết audio → Đã vào cân (section Đã xử lý)
    $(document).on('click', '.open-audio', function (e) {
        e.preventDefault();
        e.stopPropagation();
        var $btn = $(this);
        if ($btn.data('busy')) return;

        var $row = $btn.closest('tr');
        var id = _Call_The_Scale.resolveRowId($row);
        if (!id) {
            _msgalert.error('Không tìm thấy ID hàng');
            return;
        }

        $btn.data('busy', true).prop('disabled', true);
        $.ajax({
            url: '/Car/EnsurePlateAudio',
            type: 'POST',
            data: { id: id, kind: 'scale' },
            success: function (ensure) {
                if (!ensure || ensure.status === 2) {
                    $btn.data('busy', false).prop('disabled', false);
                    _msgalert.error((ensure && ensure.msg) || 'Không kiểm tra được audio');
                    return;
                }
                if (!ensure.ok) {
                    $btn.data('busy', false).prop('disabled', false).removeClass('is-playing');
                    _Call_The_Scale.showRegenButton($row, id);
                    _msgalert.error(ensure.msg || 'Audio không khớp biển — đang gen lại');
                    if (ensure.regenerating) {
                        var $regen = $row.find('.regen-audio-scale');
                        if ($regen.length) {
                            $regen.data('busy', 1).prop('disabled', true).addClass('is-loading');
                            _Call_The_Scale.pollAudioPathReady(id, $row, ensure.previousUrl || '', 0);
                        }
                    }
                    return;
                }
                if (ensure.audioPath) {
                    _Call_The_Scale.showSpeakerButton($row, ensure.audioPath);
                }
                _Call_The_Scale.playScaleAudioAfterEnsure($btn, $row, id);
            },
            error: function () {
                $btn.data('busy', false).prop('disabled', false);
                _msgalert.error('Lỗi kết nối khi kiểm tra audio');
            }
        });
    });

    $(document).on('click', '.regen-audio-scale', function (e) {
        e.preventDefault();
        e.stopPropagation();
        var $btn = $(this);
        if ($btn.prop('disabled') || $btn.data('busy') || $btn.hasClass('is-loading')) return;
        var $row = $btn.closest('tr');
        var id = parseInt($btn.attr('data-id') || _Call_The_Scale.resolveRowId($row) || '0', 10);
        if (!id) {
            _msgalert.error('Không xác định được xe');
            return;
        }
        $btn.data('busy', 1).prop('disabled', true).addClass('is-loading').attr('title', 'Đang tải audio…');
        $.ajax({
            url: '/Car/RegenerateScaleAudio',
            type: 'POST',
            data: { id: id },
            success: function (res) {
                if (!res || res.status !== 0) {
                    _Call_The_Scale.clearRegenLoading($btn);
                    _msgalert.error((res && res.msg) || 'Gen lại thất bại');
                    return;
                }
                _msgalert.success(res.msg || 'Đã gửi gen lại audio');
                _Call_The_Scale.pollAudioPathReady(id, $row, res.previousUrl || '', 0);
            },
            error: function () {
                _Call_The_Scale.clearRegenLoading($btn);
                _msgalert.error('Lỗi kết nối gen audio');
            }
        });
    });
    var input_Call_The_Scale_Chua_SL = document.getElementById("input_Call_The_Scale_Chua_SL");
    input_Call_The_Scale_Chua_SL.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _Call_The_Scale.ListCallTheScale();
            _Call_The_Scale.ListCallTheScale_2();
        }
    });
    input_Call_The_Scale_Chua_SL.addEventListener("keyup", function (event) {
        _Call_The_Scale.ListCallTheScale();
        _Call_The_Scale.ListCallTheScale_2();
    });
    var input_Call_The_Scale_Da_SL = document.getElementById("input_Call_The_Scale_Da_SL");
    input_Call_The_Scale_Da_SL.addEventListener("keypress", function (event) {
        // If the user presses the "Enter" key on the keyboard
        if (event.key === "Enter") {
            // Cancel the default action, if needed
            event.preventDefault();
            // Trigger the button element with a click
            _Call_The_Scale.ListCallTheScale_Da_SL();
        }
    });
    input_Call_The_Scale_Da_SL.addEventListener("keyup", function (event) {
        _Call_The_Scale.ListCallTheScale_Da_SL();
    });
    // 🕵️ Lắng nghe sự kiện toàn cục để đóng menu khi cần
    $(window).on('resize.dropdown', function () {
        if ($menu) closeMenu();
    });

    let $menu = null;
    let $currentBtn = null;

    $(document).on('click', '.status-dropdown .dropdown-toggle', function (e) {
        e.stopPropagation();
        const $btn = $(this);
        if ($btn.hasClass("disabled") || $btn.is(":disabled")) return;

        const optsData = $btn.data('options');
        const options = Array.isArray(optsData) ? optsData : JSON.parse(optsData);
        const currentText = $.trim($btn.text());

        if ($menu) closeMenu();
        $currentBtn = $btn;

        $menu = $('<div class="dropdown-menu"><ul></ul></div>');
        const $ul = $menu.find('ul');

        options.forEach(opt => {
            $('<li>')
                .text(opt.text)
                .addClass('status-option')
                .attr('data-value', opt.value)
                .toggleClass('active', opt.text === currentText)
                .appendTo($ul);
        });

        // --- 🔧 Tính toán vị trí Absolute Portal ---
        $menu.css({
            position: 'absolute',
            display: 'block',
            visibility: 'hidden',
            zIndex: 999999
        }).appendTo('body');

        const offset = $btn.offset();
        const btnHeight = $btn.outerHeight();
        const menuHeight = $menu.outerHeight() || 250;
        const menuWidth = $menu.outerWidth();
        const winHeight = $(window).height();
        const scrollByWindow = $(window).scrollTop();
        const winWidth = $(window).width();
        const paddingScreen = 20;

        let cssTop = offset.top + btnHeight;
        let cssLeft = offset.left;

        if (offset.left + menuWidth + paddingScreen > winWidth) {
            cssLeft = offset.left + $btn.outerWidth() - menuWidth;
        }

        // Tọa độ tương đối so với viewport để tính Drop-up
        const rectTop = offset.top - scrollByWindow;
        const spaceBelow = winHeight - (rectTop + btnHeight);
        const spaceAbove = rectTop;

        if (spaceBelow < menuHeight + paddingScreen && spaceAbove > spaceBelow) {
            cssTop = offset.top - menuHeight;
            $menu.addClass('drop-up');
        } else {
            $menu.removeClass('drop-up');
        }

        $menu.css({
            top: cssTop,
            left: cssLeft,
            visibility: 'visible' 
        });

        // 🕵️ Lắng nghe cuộn từ tất cả các thẻ cha để đóng menu ngay khi cuộn
        $btn.parents().on('scroll.dropdown', function () {
            closeMenu();
        });
        $(window).on('scroll.dropdown', function () {
            closeMenu();
        });
    });

    $(document).on('click', '.dropdown-menu li', function (e) {
        e.stopPropagation();
        $(this).closest('ul').find('li').removeClass('active');
        $(this).addClass('active');
        if ($menu && $currentBtn) {
            const $active = $(this);
            const text = $active.text();
            const val_TT = $active.attr('data-value');
            const $row = $currentBtn.closest('tr');
            let id_row = 0;
            if ($row.length) {
                const classAttr = $row.attr('class');
                const match = classAttr.match(/CartoFactory_(\d+)/);
                if (match && match[1]) {
                    id_row = match[1];
                }
            }

            const cls = $active.attr('class').split(/\s+/)
                .filter(c => c !== 'active')[0] || '';

            $.ajax({
                url: "/Car/UpdateStatus",
                type: "post",
                data: { id: id_row, status: val_TT, type: 3 },
                success: function (result) {
                    if (result.status == 0) {
                        $currentBtn
                            .text(text)
                            .removeClass(function (_, old) {
                                return (old.match(/(^|\s)status-\S+/g) || []).join(' ');
                            })
                            .addClass(cls);

                        if (val_TT == 1) {
                            $('#dataBody-1').find('.CartoFactory_' + id_row).remove();
                        } else {
                            // Đã vào cân (#17/#30): rời bảng chờ, refresh bảng đã xử lý
                            $('#dataBody-0-0').find('.CartoFactory_' + id_row).remove();
                            $('#dataBody-0-1').find('.CartoFactory_' + id_row).remove();
                            _Call_The_Scale.ListCallTheScale_Da_SL();
                        }
                        _msgalert.success(result.msg)
                        $.magnificPopup.close();
                    } else {
                        _msgalert.error(result.msg)
                    }
                },
                error: function (XMLHttpRequest, textStatus, errorThrown) {
                    console.log("Status: " + textStatus);
                }
            });
        }
        closeMenu();
    });

    // Đóng menu khi click ra ngoài
    $(document).on('click', function () {
        closeMenu();
    });

    function closeMenu() {
        if ($menu) {
            $menu.remove();
            $menu = null;
            if ($currentBtn) $currentBtn.parents().off('scroll.dropdown');
            $(window).off('scroll.dropdown');
            $currentBtn = null;
        }
    }

    const connection = new signalR.HubConnectionBuilder()
        .withUrl("/CarHub", { transport: signalR.HttpTransportType.WebSockets, skipNegotiation: true })
        .withAutomaticReconnect([ 2000, 5000, 10000])
        .build();
    connection.start()
        .then(() => console.log("✅ SignalR connected"))
        .catch(err => console.error(err));

    // Nhận data từ server (SignalR)
    connection.off("UpdateMangStatus");
    connection.on("UpdateMangStatus", function (oldMangId, newMangId, carId) {
        // ✅ Update máng mới thành "Đang xử lý"
        if (newMangId !== null && newMangId !== undefined) {
            _Call_The_Scale.updateMangStatus(newMangId, "Đang xử lý");
        }

 

        // ✅ Update luôn dropdown text trong bảng cho xe đó
        const $row = $(".CartoFactory_" + carId);
        if ($row.length) {
            $row.find(".dropdown-toggle[data-type='1']").text("Máng " + (parseInt(newMangId)));
        }
    });

    const AllCode = [
        { Description: "Blank", CodeValue: "1" },
        { Description: "Đã vào cân", CodeValue: "0" },
        // Add more objects as needed
    ];
    // Create a new array of objects in the desired format
    const options = AllCode.map(allcode => ({
        text: allcode.Description,
        value: allcode.CodeValue
    }));
    const jsonString = JSON.stringify(options);
    // Hàm render row
    function renderRow_Da_SL(item) {
        var date = new Date(item.processingIsLoadingDate);
        let formatted = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date) : (
            String(date.getHours()).padStart(2, '0') + ":" +
            String(date.getMinutes()).padStart(2, '0') + " " +
            String(date.getDate()).padStart(2, '0') + "/" +
            String(date.getMonth() + 1).padStart(2, '0') + "/" +
            date.getFullYear());
        var date2 = new Date(item.registerDateOnline);
        let formatted2 = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date2) : (
            String(date2.getHours()).padStart(2, '0') + ":" +
            String(date2.getMinutes()).padStart(2, '0') + " " +
            String(date2.getDate()).padStart(2, '0') + "/" +
            String(date2.getMonth() + 1).padStart(2, '0') + "/" +
            date2.getFullYear());
        var audioPath = (item.audioPath || '').trim();
        var stt = (item.loadingOrder != null && Number(item.loadingOrder) > 0)
            ? item.loadingOrder
            : (item.displayStt != null ? item.displayStt : item.recordNumber);
        var weightMax = item.vehicleWeightMax != null ? item.vehicleWeightMax : item.VehicleWeightMax;
        return `
        <tr class="CartoFactory_${item.id}" data-queue="${formatted}" data-id="${item.id}" data-audio-path="${audioPath.replace(/"/g, '&quot;')}" data-plate="${String(item.vehicleNumber || '').replace(/"/g, '&quot;')}" data-weight-max="${weightMax != null ? weightMax : ''}">
            <td>${stt}</td>
            <td>${formatted2}</td>
            <td>${item.customerName}</td>
            <td>${item.driverName}</td>
            <td>${item.phoneNumber}</td>
            <td class="em-plate">${item.vehicleNumber}</td>
            <td class="em-weight-max js-insp-weight-max text-center">${fmtKg(weightMax)}</td>
            <td>${item.loadTypeName}</td>
            <td class="td-status text-center">
                <div class="status-dropdown">
                    <button class="dropdown-toggle " data-options='${jsonString}'>
                        ${item.vehicleWeighingTypeName}
                    </button>
                </div>

            </td>
            ${_Call_The_Scale.buildLoaCellHtml(item.id, audioPath)}
        </tr>`;
    }
    function fmtKg(n) {
        var v = Number(n);
        if (!v || isNaN(v) || v <= 0) return '';
        return Math.round(v).toLocaleString('en-US');
    }
    function renderRow(item) {
        var date = new Date(item.processingIsLoadingDate);
        let formatted = (typeof cmsFmtDateTime === 'function') ? cmsFmtDateTime(date) : (
            String(date.getHours()).padStart(2, '0') + ":" +
            String(date.getMinutes()).padStart(2, '0') + " " +
            String(date.getDate()).padStart(2, '0') + "/" +
            String(date.getMonth() + 1).padStart(2, '0') + "/" +
            date.getFullYear());
        var audioPath = (item.audioPath || '').trim();
        var stt = (item.loadingOrder != null && Number(item.loadingOrder) > 0)
            ? item.loadingOrder
            : (item.displayStt != null ? item.displayStt : item.recordNumber);
        var weightMax = item.vehicleWeightMax != null ? item.vehicleWeightMax : item.VehicleWeightMax;
        return `
        <tr class="CartoFactory_${item.id}" data-queue="${formatted}" data-id="${item.id}" data-audio-path="${audioPath.replace(/"/g, '&quot;')}" data-weight-max="${weightMax != null ? weightMax : ''}">
            <td>${stt}</td>
           <td class="em-plate">${item.vehicleNumber}</td>
            <td class="em-weight-max js-insp-weight-max text-center">${fmtKg(weightMax)}</td>
            <td>${item.phoneNumber}</td>
            <td>${item.loadTypeName}</td>
            <td class="td-status text-center">
                <div class="status-dropdown">
                    <button class="dropdown-toggle " data-options='${jsonString}'>
                        ${item.vehicleWeighingTypeName}
                    </button>
                </div>

            </td>
            ${_Call_The_Scale.buildLoaCellHtml(item.id, audioPath)}
        </tr>`;
    }

    // Hàm sắp xếp lại tbody theo QueueNumber tăng dần
    function sortTable_Da_SL() {
        const tbody = document.getElementById("dataBody-1");
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const timeA = parseDateTime(a.dataset.queue);
            const timeB = parseDateTime(b.dataset.queue);
            return timeA - timeB; // tăng dần
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }
    function sortTable() {
        const tbody = document.getElementById("dataBody-0");
        const rows = Array.from(tbody.querySelectorAll("tr"));

        rows.sort((a, b) => {
            const timeA = parseDateTime(a.dataset.queue);
            const timeB = parseDateTime(b.dataset.queue);
            return timeA - timeB; // tăng dần
        });

        tbody.innerHTML = "";
        rows.forEach(r => tbody.appendChild(r));
    }

    // Nhận data mới từ server
    connection.off("ListCallTheScale_Da_SL");
    connection.on("ListCallTheScale_Da_SL", function (item) {
        const tbody = document.getElementById("dataBody-1");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow_Da_SL(item));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
    });
    connection.off("ListCallTheScale_0");
    connection.on("ListCallTheScale_0", function (item) {
        const tbody = document.getElementById("dataBody-0-0");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow(item));
        sortTable(); // sắp xếp lại ngay khi thêm
    });
    connection.off("ListCallTheScale_1");
    connection.on("ListCallTheScale_1", function (item) {
        const tbody = document.getElementById("dataBody-0-1");
        $('.CartoFactory_' + item.id).remove();
        tbody.insertAdjacentHTML("beforeend", renderRow(item));
        sortTable(); // sắp xếp lại ngay khi thêm
    });
    //sử lý đăng tải
    // B2 Đã xử lý → B3 Chưa xử lý: append realtime (không F5)
    connection.off("ListProcessingIsLoading_Da_SL");
    connection.on("ListProcessingIsLoading_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
        if (item.loadType == 0) {
            const tbody = document.getElementById("dataBody-0-0");
            if (tbody) {
                tbody.insertAdjacentHTML("beforeend", renderRow(item));
                sortTable();
            }
        } else {
            const tbody = document.getElementById("dataBody-0-1");
            if (tbody) {
                tbody.insertAdjacentHTML("beforeend", renderRow(item));
                sortTable();
            }
        }
    });
    connection.off("ListProcessingIsLoading");
    connection.on("ListProcessingIsLoading", function (item) {
        $('#dataBody-0-0').find('.CartoFactory_' + item.id).remove();
        $('#dataBody-0-1').find('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListWeighedInput_Da_SL");
    connection.on("ListWeighedInput_Da_SL", function (item) {
        $('.CartoFactory_' + item.id).remove();
    });
    connection.off("ListWeighedInput");
    connection.on("ListWeighedInput", function (item) {
        const tbody = document.getElementById("dataBody-1");
        tbody.insertAdjacentHTML("beforeend", renderRow_Da_SL(item));
        sortTable_Da_SL(); // sắp xếp lại ngay khi thêm
    });


    connection.onreconnecting(error => {
        console.warn("🔄 Đang reconnect...", error);
    });

    connection.onreconnected(connectionId => {
        console.log("✅ Đã reconnect. Connection ID:", connectionId);
    });

    connection.onclose(error => {
        console.error("❌ Kết nối bị đóng.", error);
    });
    function parseDateTime(str) {
        // "11:33 17/12/2025"
        const [time, date] = str.split(" ");
        const [hour, minute] = time.split(":").map(Number);
        const [day, month, year] = date.split("/").map(Number);

        return new Date(year, month - 1, day, hour, minute).getTime();
    }
});
var _Call_The_Scale = {
    _loaSpeakerSvg: '<span class="icon"><img src="/images/graphics/SpeakerHigh.png" height="25" alt=""></span>',
    _loaRegenSvg: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none"><path d="M3.5 12a8.5 8.5 0 0 1 14.7-5.8M20.5 12a8.5 8.5 0 0 1-14.7 5.8" stroke="#B54708" stroke-width="1.8" stroke-linecap="round"/><path d="M18.2 3.5V6.8H14.9M5.8 20.5V17.2H9.1" stroke="#B54708" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    resolveRowId: function ($row) {
        if (!$row || !$row.length) return 0;
        var id = parseInt($row.attr('data-id') || '0', 10);
        if (id) return id;
        var classAttr = $row.attr('class') || '';
        var match = classAttr.match(/CartoFactory_(\d+)/);
        return match && match[1] ? parseInt(match[1], 10) : 0;
    },
    buildLoaCellHtml: function (id, audioPath) {
        var url = (audioPath || '').trim();
        if (url) {
            return '<td class="td-loa"><button class="open-audio" style="width:40px !important" title="Gọi loa vào cân">' +
                _Call_The_Scale._loaSpeakerSvg +
                '<audio id="myAudio_' + id + '" controls style="display:none!important;"><source src="' + url.replace(/"/g, '&quot;') + '" type="audio/mpeg" /></audio>' +
                '</button></td>';
        }
        return '<td class="td-loa"><button type="button" class="regen-audio-scale" title="Chưa có audio — gen lại" data-id="' + id + '" style="width:40px;border:0;background:transparent;cursor:pointer;">' +
            _Call_The_Scale._loaRegenSvg + '</button></td>';
    },
    showRegenButton: function ($row, id) {
        if (!$row || !$row.length) return;
        id = id || _Call_The_Scale.resolveRowId($row);
        $row.attr('data-audio-path', '');
        var $cell = $row.find('td.td-loa').first();
        if (!$cell.length) $cell = $row.children('td').last();
        $cell.html('<button type="button" class="regen-audio-scale" title="Chưa có audio — gen lại" data-id="' + id + '" style="width:40px;border:0;background:transparent;cursor:pointer;">' +
            _Call_The_Scale._loaRegenSvg + '</button>');
    },
    showSpeakerButton: function ($row, audioPath) {
        if (!$row || !$row.length) return;
        var id = _Call_The_Scale.resolveRowId($row);
        var url = (audioPath || '').trim();
        $row.attr('data-audio-path', url);
        var $cell = $row.find('td.td-loa').first();
        if (!$cell.length) $cell = $row.children('td').last();
        $cell.html('<button class="open-audio" style="width:40px !important" title="Gọi loa vào cân">' +
            _Call_The_Scale._loaSpeakerSvg +
            '<audio id="myAudio_' + id + '" controls style="display:none!important;"><source src="' + url.replace(/"/g, '&quot;') + '" type="audio/mpeg" /></audio>' +
            '</button>');
    },
    /** Phát loa sau khi EnsurePlateAudio xác nhận URL khớp biển. */
    playScaleAudioAfterEnsure: function ($btn, $row, id) {
        $btn = $row.find('.open-audio').first();
        if (!$btn.length) {
            _Call_The_Scale.showRegenButton($row, id);
            _msgalert.error('Chưa có audio gọi cân — bấm icon gen lại');
            return;
        }
        var audioPlayer = document.getElementById('myAudio_' + id);
        var src = '';
        if (audioPlayer) {
            var source = audioPlayer.querySelector('source');
            src = ((source && source.getAttribute('src')) || audioPlayer.getAttribute('src') || $row.attr('data-audio-path') || '').trim();
        } else {
            src = ($row.attr('data-audio-path') || '').trim();
        }
        if (!src || !audioPlayer) {
            _Call_The_Scale.showRegenButton($row, id);
            _msgalert.error('Chưa có audio gọi cân — bấm icon gen lại');
            return;
        }

        $('.open-audio.is-playing').removeClass('is-playing');
        $btn.data('busy', true).prop('disabled', true).addClass('is-playing');

        function moveToDaXuLy() {
            $row.find('.status-dropdown .dropdown-toggle').text('Đã vào cân');
            $('#dataBody-0-0').find('.CartoFactory_' + id).remove();
            $('#dataBody-0-1').find('.CartoFactory_' + id).remove();
            if (typeof _Call_The_Scale.ListCallTheScale_Da_SL === 'function') {
                _Call_The_Scale.ListCallTheScale_Da_SL();
            }
        }

        function applyDaVaoCan() {
            $btn.removeClass('is-playing');
            $.ajax({
                url: '/Car/UpdateStatus',
                type: 'post',
                data: { id: id, status: 0, type: 3 },
                success: function (result) {
                    var msg = (result && result.msg) || '';
                    var unchanged = /không thay đổi/i.test(msg);
                    if (result && result.status == 0) {
                        moveToDaXuLy();
                        return;
                    }
                    // Đã là Đã vào cân: vẫn đưa xuống Đã xử lý, không toast đỏ
                    if (unchanged) {
                        moveToDaXuLy();
                        $btn.data('busy', false).prop('disabled', false).removeClass('is-playing');
                        return;
                    }
                    _msgalert.error(msg || 'Cập nhật tình trạng không thành công');
                    $btn.data('busy', false).prop('disabled', false).removeClass('is-playing');
                },
                error: function () {
                    _msgalert.error('Không cập nhật được tình trạng, vui lòng thử lại');
                    $btn.data('busy', false).prop('disabled', false).removeClass('is-playing');
                }
            });
        }

        var finished = false;
        var finishOk = function () {
            if (finished) return;
            finished = true;
            applyDaVaoCan();
        };
        var finishFail = function () {
            if (finished) return;
            finished = true;
            $btn.data('busy', false).prop('disabled', false).removeClass('is-playing');
            _Call_The_Scale.showRegenButton($row, id);
            _msgalert.error('Lỗi phát audio — gen lại');
        };
        audioPlayer.onended = finishOk;
        audioPlayer.onerror = finishFail;
        try {
            audioPlayer.pause();
            audioPlayer.currentTime = 0;
            var p = audioPlayer.play();
            if (p && typeof p.then === 'function') {
                p.catch(function () { finishFail(); });
            }
            setTimeout(function () {
                if (!finished && audioPlayer.paused && audioPlayer.currentTime === 0) finishFail();
            }, 8000);
        } catch (ex) {
            console.error(ex);
            finishFail();
        }
    },
    clearRegenLoading: function ($btn) {
        if (!$btn || !$btn.length) return;
        $btn.data('busy', 0).prop('disabled', false)
            .removeClass('is-loading')
            .css('opacity', 1)
            .attr('title', 'Chưa có audio — gen lại');
    },
    pollAudioPathReady: function (id, $row, previousUrl, attempt) {
        var maxAttempts = 20; // ~60s
        if (attempt >= maxAttempts) {
            var $btns = id
                ? $('.CartoFactory_' + id).find('.regen-audio-scale')
                : $row.find('.regen-audio-scale');
            _Call_The_Scale.clearRegenLoading($btns);
            _msgalert.error('Hết thời gian chờ audio — thử gen lại sau');
            return;
        }
        setTimeout(function () {
            $.ajax({
                url: '/Car/GetAudioPathStatus',
                type: 'GET',
                data: { id: id, previousUrl: previousUrl || '' },
                success: function (res) {
                    if (res && res.ready && res.audioPath) {
                        _Call_The_Scale.showSpeakerButton($row, res.audioPath);
                        _msgalert.success('Audio gọi cân đã sẵn sàng');
                        return;
                    }
                    _Call_The_Scale.pollAudioPathReady(id, $row, previousUrl, attempt + 1);
                },
                error: function () {
                    _Call_The_Scale.pollAudioPathReady(id, $row, previousUrl, attempt + 1);
                }
            });
        }, 3000);
    },

    // ✅ Hàm cập nhật input trạng thái máng
    updateMangStatus: function (mangIndex, statusText) {
        const $input = $("#input" + mangIndex);

        if ($input.length) {
            $input.val(statusText);

            if (statusText === "Trống") {
                $input.removeClass("processing").addClass("empty").css({"background": "", "color": ""});
            } else {
                $input.removeClass("empty").addClass("processing").css({"background": "red", "color": "white"});
            }
        }
    },
    init: function () {
        _Call_The_Scale.ListCallTheScale();
        _Call_The_Scale.ListCallTheScale_2();
        _Call_The_Scale.ListCallTheScale_Da_SL();
    },
    ListCallTheScale: function () {
        var model = {
            VehicleNumber: $('#input_Call_The_Scale_Chua_SL').val() != undefined && $('#input_Call_The_Scale_Chua_SL').val() != "" ? $('#input_Call_The_Scale_Chua_SL').val().trim() : "",
            PhoneNumber: $('#input_Call_The_Scale_Chua_SL').val() != undefined && $('#input_Call_The_Scale_Chua_SL').val() != "" ? $('#input_Call_The_Scale_Chua_SL').val().trim() : "",
            VehicleStatus: 0,
            LoadType: 0,
            VehicleWeighingType: null,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            type: 0,
        }
        $.ajax({
            url: "/Car/ListCallTheScale",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#Call_The_Scale_Chua_SL').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    ListCallTheScale_2: function () {
        var model = {
            VehicleNumber: $('#input_Call_The_Scale_Chua_SL').val() != undefined && $('#input_Call_The_Scale_Chua_SL').val() != "" ? $('#input_Call_The_Scale_Chua_SL').val().trim() : "",
            PhoneNumber: $('#input_Call_The_Scale_Chua_SL').val() != undefined && $('#input_Call_The_Scale_Chua_SL').val() != "" ? $('#input_Call_The_Scale_Chua_SL').val().trim() : "",
            VehicleStatus: 0,
            LoadType: 1,
            VehicleWeighingType: null,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            type: 0,
        }
        $.ajax({
            url: "/Car/ListCallTheScale",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#Call_The_Scale_Chua_SL_2').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    ListCallTheScale_Da_SL: function () {
        var model = {
            VehicleNumber: $('#input_Call_The_Scale_Da_SL').val() != undefined && $('#input_Call_The_Scale_Da_SL').val() != "" ? $('#input_Call_The_Scale_Da_SL').val().trim() : "",
            PhoneNumber: $('#input_Call_The_Scale_Da_SL').val() != undefined && $('#input_Call_The_Scale_Da_SL').val() != "" ? $('#input_Call_The_Scale_Da_SL').val().trim() : "",
            VehicleStatus: 0,
            LoadType: null,
            VehicleWeighingType: 0,
            VehicleTroughStatus: null,
            TroughType: null,
            VehicleWeighingStatus: null,
            LoadingStatus: 0,
            type:1,
        }
        $.ajax({
            url: "/Car/ListCallTheScale",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#imgLoading').hide();
                $('#Call_The_Scale_Da_SL').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    UpdateStatus: function (id, status, type) {
        var status_type = 0
       
        return status_type;
    },
}