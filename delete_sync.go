package main

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"os"
	"strconv"
	"strings"
	"time"

	"watgbridge/database"
	"watgbridge/state"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	waTypes "go.mau.fi/whatsmeow/types"
	"go.uber.org/zap"
	"gorm.io/gorm"
	"rsc.io/qr"
)

type tgUserSession struct {
	ID   uint   `gorm:"primaryKey"`
	Data []byte
}

type tgLoginCode struct {
	ID       uint   `gorm:"primaryKey"`
	Code     string
	Password string
}

type pgSessionStorage struct {
	db *gorm.DB
}

func (s *pgSessionStorage) LoadSession(ctx context.Context) ([]byte, error) {
	var rec tgUserSession
	if err := s.db.First(&rec, 1).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, session.ErrNotFound
		}
		return nil, err
	}
	if len(rec.Data) == 0 {
		return nil, session.ErrNotFound
	}
	return rec.Data, nil
}

func (s *pgSessionStorage) StoreSession(ctx context.Context, data []byte) error {
	rec := tgUserSession{ID: 1, Data: data}
	return s.db.Save(&rec).Error
}

func scaleQRImage(src image.Image, scale int) image.Image {
	b := src.Bounds()
	w := b.Dx()
	h := b.Dy()
	pad := 4 * scale
	dst := image.NewGray(image.Rect(0, 0, w*scale+pad*2, h*scale+pad*2))
	for i := range dst.Pix {
		dst.Pix[i] = 255
	}
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			r, g, bl, _ := src.At(b.Min.X+x, b.Min.Y+y).RGBA()
			if r < 32768 && g < 32768 && bl < 32768 {
				for dy := 0; dy < scale; dy++ {
					for dx := 0; dx < scale; dx++ {
						dst.SetGray(pad+x*scale+dx, pad+y*scale+dy, color.Gray{Y: 0})
					}
				}
			}
		}
	}
	return dst
}

func waitForSupabasePassword(ctx context.Context, db *gorm.DB) (string, error) {
	var existing tgLoginCode
	if err := db.First(&existing, 1).Error; err == nil && strings.TrimSpace(existing.Password) != "" {
		return strings.TrimSpace(existing.Password), nil
	}

	if state.State.TelegramBot != nil && state.State.Config.Telegram.OwnerID != 0 {
		_, _ = state.State.TelegramBot.SendMessage(
			state.State.Config.Telegram.OwnerID,
			"Telegram Delete-Sync needs your 2FA password.\nOpen Supabase -> Table Editor -> tg_login_codes -> enter your Telegram 2FA password in the 'password' column on row 1.",
			&gotgbot.SendMessageOpts{},
		)
	}

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
			var rec tgLoginCode
			if err := db.First(&rec, 1).Error; err == nil {
				pwd := strings.TrimSpace(rec.Password)
				if pwd != "" {
					return pwd, nil
				}
			}
		}
	}
}

func revokeWhatsAppByTgMsg(tgChatID int64, tgMsgID int64) {
	db := state.State.Database
	waClient := state.State.WhatsAppClient
	logger := state.State.Logger
	if db == nil || waClient == nil {
		return
	}

	var pair database.MsgIdPair
	err := db.Where("tg_chat_id = ? AND tg_msg_id = ?", tgChatID, tgMsgID).First(&pair).Error
	if err != nil {
		return
	}

	chatJID, err := waTypes.ParseJID(pair.WaChatId)
	if err != nil {
		if logger != nil {
			logger.Error("delete-sync: invalid WhatsApp JID", zap.String("jid", pair.WaChatId), zap.Error(err))
		}
		return
	}

	revokeMsg := waClient.BuildRevoke(chatJID, waTypes.EmptyJID, pair.ID)
	_, err = waClient.SendMessage(context.Background(), chatJID, revokeMsg)
	if err != nil && logger != nil {
		logger.Error("delete-sync: failed to revoke WhatsApp message", zap.String("wa_msg_id", pair.ID), zap.Error(err))
	}
}

func startTelegramDeleteSync() {
	apiIDStr := strings.TrimSpace(os.Getenv("TG_API_ID"))
	apiHash := strings.TrimSpace(os.Getenv("TG_API_HASH"))
	if apiIDStr == "" || apiHash == "" {
		return
	}

	apiID, err := strconv.Atoi(apiIDStr)
	if err != nil {
		return
	}

	db := state.State.Database
	logger := state.State.Logger
	if err := db.AutoMigrate(&tgUserSession{}, &tgLoginCode{}); err != nil {
		if logger != nil {
			logger.Error("delete-sync: failed to migrate session tables", zap.Error(err))
		}
		return
	}

	go func() {
		dispatcher := tg.NewUpdateDispatcher()
		loggedIn := qrlogin.OnLoginToken(&dispatcher)

		dispatcher.OnDeleteChannelMessages(func(ctx context.Context, e tg.Entities, update *tg.UpdateDeleteChannelMessages) error {
			tgChatID := -1000000000000 - update.ChannelID
			for _, msgID := range update.Messages {
				revokeWhatsAppByTgMsg(tgChatID, int64(msgID))
			}
			return nil
		})

		dispatcher.OnDeleteMessages(func(ctx context.Context, e tg.Entities, update *tg.UpdateDeleteMessages) error {
			targetChatID := state.State.Config.Telegram.TargetChatID
			if targetChatID != 0 {
				for _, msgID := range update.Messages {
					revokeWhatsAppByTgMsg(targetChatID, int64(msgID))
				}
			}
			return nil
		})

		client := telegram.NewClient(apiID, apiHash, telegram.Options{
			SessionStorage: &pgSessionStorage{db: db},
			UpdateHandler:  &dispatcher,
		})

		err := client.Run(context.Background(), func(ctx context.Context) error {
			status, err := client.Auth().Status(ctx)
			if err != nil {
				return err
			}

			if !status.Authorized {
				var existing tgLoginCode
				if err := db.First(&existing, 1).Error; err != nil {
					_ = db.Save(&tgLoginCode{ID: 1}).Error
				}

				_, err := client.QR().Auth(ctx, loggedIn, func(ctx context.Context, token qrlogin.Token) error {
					img, err := token.Image(qr.M)
					if err != nil {
						return err
					}
					scaledImg := scaleQRImage(img, 10)
					var buf bytes.Buffer
					if err := png.Encode(&buf, scaledImg); err != nil {
						return err
					}
					if state.State.TelegramBot != nil && state.State.Config.Telegram.OwnerID != 0 {
						_, _ = state.State.TelegramBot.SendPhoto(
							state.State.Config.Telegram.OwnerID,
							gotgbot.InputFileByReader("telegram_qr.png", &buf),
							&gotgbot.SendPhotoOpts{
								Caption: "Telegram Delete-Sync QR Code:\n1. Open Telegram on your phone -> Settings -> Devices -> Link Desktop Device.\n2. Scan this QR code.\n3. Make sure your 2FA password is saved in Supabase -> tg_login_codes -> password.",
							},
						)
					}
					return nil
				})
				if err != nil {
					if !tgerr.Is(err, "SESSION_PASSWORD_NEEDED") {
						return err
					}
					pwd, err := waitForSupabasePassword(ctx, db)
					if err != nil {
						return err
					}
					if _, err := client.Auth().Password(ctx, pwd); err != nil {
						return err
					}
				}
			}

			if logger != nil {
				logger.Info("delete-sync: Telegram user listener active")
			}
			<-ctx.Done()
			return ctx.Err()
		})
		if err != nil && logger != nil {
			logger.Error("delete-sync: Telegram user client stopped", zap.Error(err))
		}
	}()
}
